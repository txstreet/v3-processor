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
		{"GET", site + ",https://main.example", "https://main.example", "https://main.example", 200},
		{"OPTIONS", site + ",https://main.example", site, site, 204},
		{"GET", site + ",https://main.example", site + ".evil.test", "", 403},
		{"GET", site + ",https://main.example", "null", "", 403},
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

func TestOriginOnConditionalResponse(t *testing.T) {
	site := "https://main.example"
	handler := browserRelay(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(304) }), "https://beta.example,"+site)
	req := httptest.NewRequest("GET", "/blocks/btc", nil)
	req.Header.Set("Origin", site)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	if w.Code != 304 || w.Header().Get("Access-Control-Allow-Origin") != site || w.Header().Get("Vary") != "Origin" {
		t.Fatal(w.Header())
	}
	req.Header.Add("Origin", site)
	w = httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	if w.Code != 403 {
		t.Fatal("multiple origins accepted")
	}
}
