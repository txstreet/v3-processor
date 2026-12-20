package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestSourceSelection(t *testing.T) {
	mux := http.NewServeMux()
	registerPools(mux)
	get := func(url string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("GET", "/pool/eth?"+url, nil))
		return w
	}
	if get("source=other").Code != 400 {
		t.Fatal("unknown source accepted")
	}
	if get("source=tatum").Code != 400 {
		t.Fatal("standalone Tatum source still active")
	}
	w := httptest.NewRecorder()
	capabilities(w, httptest.NewRequest("GET", "/capabilities", nil))
	var info struct{ PoolSources map[string][]poolSource }
	if err := json.Unmarshal(w.Body.Bytes(), &info); err != nil {
		t.Fatal(err)
	}
	sources := info.PoolSources["eth"]
	if len(sources) != 2 || sources[0].ID != "publicnode" || sources[1].ID != "txcity" {
		t.Fatal(sources)
	}
}
func TestSnapshotOutage(t *testing.T) {
	responses(t, `{"result":{"pending":{},"queued":{}}}`, `{"error":{"code":429}}`, `{"result":{"pending":{},"queued":{}}}`)
	h := snapshotHandler("tatum", 0*time.Second, func() (*Snapshot, error) { return ethereumSnapshot(tatumRPC) })
	for _, expected := range []int{200, 503, 200} {
		w := httptest.NewRecorder()
		h(w, httptest.NewRequest("GET", "/", nil))
		if w.Code != expected {
			t.Fatal(w.Code)
		}
	}
}
