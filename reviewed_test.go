package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

func TestLiveReview(t *testing.T) {
	path := t.TempDir() + "/registry.json"
	s := newReviewStore(path, newProjectIndex())
	get := func(tag string, code int, want string) {
		t.Helper()
		r := httptest.NewRequest("GET", "/registry/1/reviewed", nil)
		r.Header.Set("If-None-Match", tag)
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		if w.Code != code || w.Header().Get("ETag") != want || (code == 304 && w.Body.Len() != 0) {
			t.Fatal(w.Code, w.Header())
		}
	}
	replace := func(body []byte) {
		t.Helper()
		if err := os.WriteFile(path+".new", body, 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(path+".new", path); err != nil {
			t.Fatal(err)
		}
		s.nextCheck = time.Time{}
	}
	get("", 200, `"1"`)
	d, err := decodeReview(s.payload)
	if err != nil {
		t.Fatal(err)
	}
	addr := "0x1111111111111111111111111111111111111111"
	d.Entries[addr] = contract{Name: "Test", House: "uniswap", Category: "router", Source: "Test"}
	s.tokens = []token{{ChainID: 1, Address: addr, Symbol: "UNTRUSTED"}}
	d.Revision = 2
	body, _ := json.Marshal(d)
	replace(body)
	get(`"1"`, 200, `"2"`)
	if s.index.known[addr].Name != "Test" {
		t.Fatal("missing reviewed override")
	}
	d.Revision = 3
	d.Projects[0].Site = "javascript:alert(1)"
	bad, _ := json.Marshal(d)
	for _, b := range [][]byte{bad, body[:10], append(body, 'x'), []byte(`{}`)} {
		replace(b)
		get(`"2"`, 304, `"2"`)
	}
	fallback := newReviewStore("", newProjectIndex())
	replace(fallback.payload)
	get(`"2"`, 304, `"2"`)
	fallback.current.Revision = 4
	rollback, _ := json.Marshal(fallback.current)
	replace(rollback)
	get("", 200, `"4"`)
	if s.index.known[addr].House != "" {
		t.Fatal("rollback retained reviewed house")
	}
}

func TestPublishReview(t *testing.T) {
	path := t.TempDir() + "/registry.json"
	live := newReviewStore(path, newProjectIndex())
	next, _ := decodeReview(live.payload)
	next.Revision = 2
	next.Projects[0].Note = "New note"
	pack := func(base int64) io.Reader {
		b, _ := json.Marshal(map[string]any{"base": base, "release": next})
		return bytes.NewReader(b)
	}
	if rev, err := installReview(path, pack(1)); err != nil || rev != 2 {
		t.Fatal(rev, err)
	}
	d, _ := live.snapshot()
	if d.Projects[0].Note != "New note" {
		t.Fatal("update not applied")
	}
	next.Revision = 3
	if _, err := installReview(path, pack(1)); err == nil {
		t.Fatal("stale writer")
	}
	delete(next.Entries, "0x7a250d5630b4cf539739df2c5dacb4c659f2488d")
	if _, err := installReview(path, pack(2)); err == nil {
		t.Fatal("removed historical address")
	}
	if _, err := installReview(path, strings.NewReader(`{"base":2,"rollback":true}`)); err != nil {
		t.Fatal(err)
	}
	live.nextCheck = time.Time{}
	d, _ = live.snapshot()
	if d.Revision <= 2 || d.Projects[0].Note == "New note" {
		t.Fatal("rollback failed")
	}
}
