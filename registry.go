package main

import (
	_ "embed"
	"encoding/json"
	"maps"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

//go:embed contracts.json
var curated []byte

type contract struct {
	Decimals *int   `json:"decimals,omitempty"`
	Name     string `json:"name"`
	Source   string `json:"source"`
	Category string `json:"category"`
	House    string `json:"house,omitempty"`
	LogoURI  string `json:"logoURI,omitempty"`
}
type token struct {
	Decimals                 *int
	ChainID                  int
	Address, Symbol, LogoURI string
}

var addressPattern = regexp.MustCompile("^0x[0-9a-f]{40}$")
var symbolPattern = regexp.MustCompile("^[a-zA-Z0-9._+-]{1,24}$")

// Metadata only. The relay never fetches an asset URL from a token list.
func logoURI(value string) string {
	if len(value) > 512 {
		return ""
	}
	u, err := url.Parse(value)
	if err != nil || u.Scheme != "https" || u.User != nil || u.Port() != "" {
		return ""
	}
	switch u.Hostname() {
	case "assets.coingecko.com", "coin-images.coingecko.com", "s2.coinmarketcap.com", "assets.kraken.com":
		return value
	case "raw.githubusercontent.com":
		if strings.HasPrefix(u.Path, "/trustwallet/assets/") || strings.HasPrefix(u.Path, "/Uniswap/") {
			return value
		}
	}
	return ""
}
func contracts(tokens []token) map[string]contract {
	entries := map[string]contract{}
	if err := json.Unmarshal(curated, &entries); err != nil {
		panic(err)
	}
	return mergeTokens(entries, tokens)
}
func mergeTokens(base map[string]contract, tokens []token) map[string]contract {
	entries := maps.Clone(base)
	for _, t := range tokens {
		address := strings.ToLower(t.Address)
		if t.ChainID != 1 || !addressPattern.MatchString(address) || !symbolPattern.MatchString(t.Symbol) {
			continue
		}
		entry, exists := entries[address]
		if !exists {
			entry = contract{Name: t.Symbol, Source: "Uniswap default list", Category: "token"}
		}
		if entry.LogoURI == "" && (entry.Source != "TxStreet" || entry.House == "weth") {
			entry.LogoURI = logoURI(t.LogoURI)
		}
		if t.Decimals != nil && *t.Decimals >= 0 && *t.Decimals <= 255 {
			entry.Decimals = t.Decimals
		}
		entries[address] = entry
	}
	return entries
}
func registerRegistry(mux *http.ServeMux, projects *projectIndex) {

	path := os.Getenv("TXSTREET_REGISTRY")
	if path == "" {
		path = "/etc/txstreet-registry.json"
	}
	store := newReviewStore(path, projects)
	store.snapshot()
	mux.HandleFunc("GET /registry/1/observed", func(w http.ResponseWriter, r *http.Request) {
		d, _ := store.snapshot()
		w.Header().Set("X-Registry-Revision", strconv.FormatInt(d.Revision, 10))
		projects.ServeHTTP(w, r)
	})
	mux.Handle("GET /registry/1/reviewed", store)
	var mu sync.Mutex
	var next time.Time
	mux.HandleFunc("GET /registry/1", func(w http.ResponseWriter, r *http.Request) {
		store.snapshot()
		mu.Lock()
		refresh := time.Now().After(next)
		if refresh {
			next = time.Now().Add(time.Hour)
		}
		mu.Unlock()
		if refresh {
			var list struct{ Tokens []token }
			if read("https://tokens.uniswap.org", nil, &list) == nil {
				store.Lock()
				candidate := mergeTokens(store.current.Entries, list.Tokens)
				if len(candidate) > len(store.current.Entries) && len(candidate)*2 >= len(mergeTokens(store.current.Entries, store.tokens)) {
					store.tokens = list.Tokens
					store.merge()
					mu.Lock()
					next = time.Now().Add(24 * time.Hour)
					mu.Unlock()
				}
				store.Unlock()
			}
		}
		store.Lock()
		projects.Lock()
		entries := projects.known
		projects.Unlock()
		data := map[string]any{"version": 1, "chainId": 1, "updatedAt": store.updated, "entries": entries}
		store.Unlock()
		w.Header().Set("Cache-Control", "public, max-age=3600")
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(data)
	})
}
func callSelector(input string) string {
	if input == "0x" {
		return "empty"
	}
	if len(input) < 10 || !strings.HasPrefix(input, "0x") {
		return ""
	}
	return strings.ToLower(input[:10])
}
