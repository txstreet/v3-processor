package main

import (
	_ "embed"
	"encoding/json"
	"net/http"
	"net/url"
	"regexp"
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
	mux.Handle("GET /registry/1/observed", projects)
	var mu sync.Mutex
	var next time.Time
	var updated int64
	entries := contracts(nil)
	mux.HandleFunc("GET /registry/1", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		if time.Now().After(next) {
			next = time.Now().Add(time.Hour)
			var list struct{ Tokens []token }
			if read("https://tokens.uniswap.org", nil, &list) == nil {
				candidate := contracts(list.Tokens)
				if len(candidate) > len(contracts(nil)) && len(candidate)*2 >= len(entries) {
					entries = candidate
					projects.Lock()
					projects.known = candidate
					projects.Unlock()
					updated = time.Now().UnixMilli()
					next = time.Now().Add(24 * time.Hour)
				}
			}
		}
		data := map[string]any{"version": 1, "chainId": 1, "updatedAt": updated, "entries": entries}
		mu.Unlock()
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
