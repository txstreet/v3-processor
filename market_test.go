package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestMarketCache(t *testing.T) {
	responses(t, `[{"id":"ethereum","current_price":10,"last_updated":"`+time.Now().UTC().Format(time.RFC3339)+`"},{"id":"bitcoin","current_price":1,"last_updated":"2020-01-01T00:00:00Z"}]`)
	mux := http.NewServeMux()
	registerMarket(mux)
	for range 2 {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("GET", "/market", nil))
		var data map[string]quote
		if json.Unmarshal(w.Body.Bytes(), &data) != nil || len(data) != 1 || data["eth"].Price != 10 {
			t.Fatal(w.Body.String())
		}
	}
}
