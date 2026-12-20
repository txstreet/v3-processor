package main

import (
	"encoding/json"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Only normalized public fields leave this adapter. Never return upstream
// errors or request URLs, which may include the server's credential.
type indexedRow struct {
	Hash     string `json:"hash"`
	Block    string `json:"blockNumber"`
	Time     string `json:"timeStamp"`
	From     string `json:"from"`
	To       string `json:"to"`
	Value    string `json:"value"`
	Contract string `json:"contractAddress"`
	Symbol   string `json:"tokenSymbol"`
	Decimals string `json:"tokenDecimal"`
	Token    string `json:"tokenID"`
	Error    string `json:"isError"`
}

func registerHistory(mux *http.ServeMux, key string) {
	type cached struct {
		rows  []indexedRow
		until time.Time
	}
	var mu sync.Mutex
	cache := map[string]cached{}
	var next time.Time
	mux.HandleFunc("GET /history/eth/{id}/{kind}", func(w http.ResponseWriter, r *http.Request) {
		id, kind := r.PathValue("id"), r.PathValue("kind")
		page, err := strconv.Atoi(r.URL.Query().Get("page"))
		action := map[string]string{"transactions": "txlist", "tokens": "tokentx", "nfts": "tokennfttx", "internal": "txlistinternal"}[kind]
		if err != nil || page < 1 || page > 100 || !addressPattern.MatchString(id) || action == "" {
			http.Error(w, "Invalid query", 400)
			return
		}
		if key == "" {
			http.Error(w, "History disabled", 404)
			return
		}
		k := id + ":" + kind + ":" + strconv.Itoa(page)
		mu.Lock()
		now := time.Now()
		if hit, ok := cache[k]; ok && now.Before(hit.until) {
			mu.Unlock()
			lookupJSON(w, hit.rows)
			return
		}
		if now.Before(next) {
			mu.Unlock()
			http.Error(w, "Try again shortly", 429)
			return
		}
		next = now.Add(time.Second)
		mu.Unlock()
		params := url.Values{"chainid": {"1"}, "module": {"account"}, "action": {action}, "address": {id}, "page": {strconv.Itoa(page)}, "offset": {"25"}, "sort": {"desc"}, "apikey": {key}}
		var result struct {
			Status, Message string
			Result          json.RawMessage
		}
		var rows []indexedRow
		if read("https://api.etherscan.io/v2/api?"+params.Encode(), nil, &result) != nil ||
			(result.Status != "1" && !strings.EqualFold(result.Message, "No transactions found")) ||
			json.Unmarshal(result.Result, &rows) != nil || rows == nil || len(rows) > 25 {
			http.Error(w, "Indexed data unavailable", 502)
			return
		}
		for _, row := range rows {
			if !isChainHash("eth", row.Hash) || !(strings.EqualFold(row.From, id) || strings.EqualFold(row.To, id) || strings.EqualFold(row.Contract, id)) {
				http.Error(w, "Invalid history row", 502)
				return
			}
		}
		mu.Lock()
		if len(cache) >= 256 {
			for k := range cache {
				delete(cache, k)
				break
			}
		}
		cache[k] = cached{rows, now.Add(time.Minute)}
		mu.Unlock()
		lookupJSON(w, rows)
	})
}
