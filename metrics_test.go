package main

import (
	"encoding/json"
	"github.com/gorilla/websocket"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMetricsBoundary(t *testing.T) {
	m := traffic["eth"]
	before := m.Bytes.Load()
	mux := http.NewServeMux()
	mux.HandleFunc("/stream/eth", func(w http.ResponseWriter, r *http.Request) {
		u := websocket.Upgrader{EnableCompression: true}
		c, err := u.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer c.Close()
		c.WriteMessage(1, []byte(strings.Repeat("x", 50000)))
	})
	s := httptest.NewServer(measured(mux))
	defer s.Close()
	d := websocket.Dialer{EnableCompression: true}
	c, _, err := d.Dial("ws"+strings.TrimPrefix(s.URL, "http")+"/stream/eth?privateExample", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_, b, err := c.ReadMessage()
	if err != nil || len(b) != 50000 {
		t.Fatal(err)
	}
	c.ReadMessage()
	if n := m.Bytes.Load() - before; n <= 0 || n >= 50000 {
		t.Fatal(n)
	}
	r := httptest.NewRequest("GET", "/metrics", nil)
	w := httptest.NewRecorder()
	measured(mux).ServeHTTP(w, r)
	if w.Code != 404 {
		t.Fatal("metrics exposed")
	}
	w = httptest.NewRecorder()
	metricsHandler(&poolHub{}, t.TempDir())(w, r)
	if !json.Valid(w.Body.Bytes()) || strings.Contains(w.Body.String(), "privateExample") {
		t.Fatal("invalid metrics")
	}
}
