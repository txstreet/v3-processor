// TxStreet Processor and read-only street-lab/1 API.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

type Rider struct {
	ID   string `json:"id"`
	Fee  int    `json:"fee"`
	Size int    `json:"size"`
}

func scenario(chain string) []Rider {
	salt := 13
	if chain == "btc" {
		salt = 37
	}
	rows := make([]Rider, 120)
	for i := range rows {
		n := (i*71 + salt + i*i*11) % 997
		rows[i] = Rider{fmt.Sprintf("%s-%03d", chain, i+1), 1 + n%89, 1 + n%5}
	}
	return rows
}

type poolSource struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	PollMs int    `json:"pollMs"`
}

var rollupsEnabled = os.Getenv("VITE_ROLLUPS") == "1"

func capabilities(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	modules := []string{"xmr-websocket", "scenario", "fees", "blocks", "statistics", "market", "pool", "pool-deltas", "pool-comparison", "registry", "observed-projects", "transactions", "search", "head", "receipts", "outspends", "utxos"}
	if os.Getenv("TXSTREET_EPHEMERAL") != "1" {
		modules = append(modules, "series", "pool-websocket")
		if os.Getenv("TXSTREET_CITY_STREAM") == "1" {
			modules = append(modules, "txcity-early")
		}
	}
	if rollupsEnabled {
		modules = append(modules, "rollups")
	}
	if os.Getenv("ETHERSCAN_API_KEY") != "" {
		modules = append(modules, "eth-history")
	}
	json.NewEncoder(w).Encode(map[string]any{
		"streetSources": map[string]string{"xmr": "/street/xmr"}, "profile": "street-lab/1", "networks": []string{"eth", "btc", "ltc", "bch"},
		"modules":      modules,
		"blockSources": map[string]string{"eth": "PublicNode", "btc": "mempool.space", "ltc": "Litecoin Space", "bch": "Chaingraph"},
		"poolSources":  map[string][]poolSource{"eth": {{"publicnode", "TxStreet Pool", 1100}, {"txcity", "TxCity · limited", 1500}}},
	})
}
func main() {
	if len(os.Args) == 2 && os.Args[1] == "install-review" {
		revision, err := installReview("/etc/txstreet-registry.json", os.Stdin)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(revision)
		return
	}
	store, done, err := startup()
	if err != nil {
		log.Fatal(err)
	}
	if done {
		return
	}
	path, err := publicNodePath()
	if err != nil {
		log.Fatal(err)
	}
	ethHTTPClient = &ethHTTP{keyPath: path}
	metricsOn := store != nil && os.Getenv("TXSTREET_METRICS") == "1"
	if metricsOn {
		client.Transport = measuredTransport{http.DefaultTransport}
	}
	eth := registerPools(http.DefaultServeMux)
	eth.projects = newProjectIndex()
	stop := make(chan struct{})
	doneWriting := make(chan struct{}, 2)
	if store != nil {
		for chain, hub := range map[string]*poolHub{"eth": eth, "btc": eth.btc} {
			hub.incoming = make(chan arrival, 8192)
			go store.watch(hub, chain, stop, doneWriting)
		}
	}
	if store != nil {
		if err := store.restoreProjects(eth.projects); err != nil {
			log.Fatal(err)
		}
	}
	key := puddleKey()
	cityEnabled := store != nil && os.Getenv("TXSTREET_CITY_STREAM") == "1"
	if store != nil && (cityEnabled || key != "") {
		eth.coverage = &coverageWindow{cityEnabled: cityEnabled, puddleEnabled: key != ""}
	}
	eth.alwaysOn = store != nil || os.Getenv("ETH_STREAM_ALWAYS_ON") == "1"
	if store != nil && key != "" && os.Getenv("TXSTREET_PUDDLE_RECEIPTS") != "0" {
		eth.receipts = &receiptCache{}
		go eth.runPuddleFeed(puddleReceiptURL, key, stop)
	}
	heads := registerLive(http.DefaultServeMux, eth)
	if eth.alwaysOn {
		eth.ready = make(chan struct{})
		go eth.run()
		if store != nil && key != "" {
			go eth.runPuddleFeed(puddleURL, key, stop)
		}
		if cityEnabled {
			eth.city.running = true
			go eth.city.run()
		}
	}
	fees := registerNetwork(http.DefaultServeMux)
	if rollupsEnabled {
		registerRollups(http.DefaultServeMux)
	}
	xmr := newMonero()
	registerCityPools(http.DefaultServeMux, xmr)
	http.Handle("GET /street/xmr", xmr)
	http.HandleFunc("GET /street/xmr/{kind}/{id}", xmr.record)
	http.HandleFunc("GET /stream/xmr", xmr.stream)
	registerSearch(http.DefaultServeMux)
	registerHistory(http.DefaultServeMux, os.Getenv("ETHERSCAN_API_KEY"))
	registerCash(http.DefaultServeMux)
	ltc := registerLitecoin(http.DefaultServeMux)
	registerRegistry(http.DefaultServeMux, eth.projects)
	go eth.projects.run()
	if store != nil {
		eth.btc.alwaysOn = true
		eth.btc.ready = make(chan struct{})
		go eth.btc.run()
		store.serve(http.DefaultServeMux, eth)
		for _, chain := range []string{"eth", "btc", "ltc"} {
			hub := map[string]*poolHub{"eth": eth, "btc": eth.btc}[chain]
			go store.collect(chain, hub, ltc, heads[chain], fees[chain])
		}
		go store.maintain()
	}
	http.HandleFunc("GET /capabilities", capabilities)
	http.HandleFunc("GET /scenario/{chain}", func(w http.ResponseWriter, r *http.Request) {
		c := r.PathValue("chain")
		if c != "eth" && c != "btc" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(scenario(c))
	})
	addr := "127.0.0.1:5183"
	if port := os.Getenv("PORT"); port != "" {
		host := os.Getenv("TXSTREET_HOST")
		if host == "" {
			host = "0.0.0.0"
		}
		addr = host + ":" + port
	}
	var api http.Handler = browserRelay(http.DefaultServeMux, os.Getenv("TXSTREET_WEB_ORIGIN"))
	if metricsOn {
		go serveMetrics(eth, store.dir)
		api = measured(api)
	}
	server := &http.Server{
		Addr: addr, Handler: site(api),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second,
		WriteTimeout: 60 * time.Second, IdleTimeout: 75 * time.Second,
	}
	log.Printf("TxStreet listening on %s", addr)
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	go func() { <-ctx.Done(); server.Close() }()
	if e := server.ListenAndServe(); e != nil && !errors.Is(e, http.ErrServerClosed) {
		log.Fatal(e)
	}
	if store != nil {
		close(stop)
		<-doneWriting
		<-doneWriting
		store.db.Close()
	}
}
