package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestRelayBrowserOrigins(t *testing.T) {
	const site = "https://beta.example"
	mux := http.NewServeMux()
	mux.HandleFunc("GET /capabilities", capabilities)
	for _, c := range []struct {
		method, configured, from, allow string
		status                          int
	}{
		{"GET", site, site, site, 200},
		{"GET", site, "", "", 200},
		{"GET", site, "https://elsewhere.example", "", 403},
		{"OPTIONS", site, site, site, 204},
		{"POST", site, site, site, 405},
		{"GET", "", site, "", 200},
	} {
		req := httptest.NewRequest(c.method, "/capabilities", nil)
		req.Header.Set("Origin", c.from)
		req.Header.Set("Access-Control-Request-Method", "GET")
		got := httptest.NewRecorder()
		browserRelay(mux, c.configured).ServeHTTP(got, req)
		if got.Code != c.status || got.Header().Get("Access-Control-Allow-Origin") != c.allow {
			t.Errorf("%+v returned %d %v", c, got.Code, got.Header())
		}
		if c.method == "OPTIONS" && got.Header().Get("Access-Control-Allow-Headers") != "If-None-Match" {
			t.Error("conditional block requests need preflight")
		}
	}
}
