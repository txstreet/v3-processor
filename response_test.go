package main

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

func TestWireResponseConcurrentReaders(t *testing.T) {
	var built atomic.Int32
	out := newWireResponse(func() any { built.Add(1); return []int{1, 2, 3} })
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if i%3 == 0 {
				if _, err := out.frame(); err != nil {
					t.Error(err)
				}
				return
			}
			req := httptest.NewRequest("GET", "/", nil)
			if i%3 == 1 {
				req.Header.Set("Accept-Encoding", "br, GZIP; q=0.9")
			} else {
				req.Header.Set("Accept-Encoding", "gzip;q=0, identity")
			}
			w := httptest.NewRecorder()
			out.serve(w, req)
			var body io.Reader = w.Body
			if compressed := w.Header().Get("Content-Encoding") == "gzip"; compressed != (i%3 == 1) {
				t.Error("encoding mismatch")
				return
			} else if compressed {
				z, err := gzip.NewReader(body)
				if err != nil {
					t.Error(err)
					return
				}
				defer z.Close()
				body = z
			}
			b, err := io.ReadAll(body)
			if err != nil || string(b) != "[1,2,3]\n" {
				t.Errorf("bad response %q %v", b, err)
			}
		}()
	}
	wg.Wait()
	if built.Load() != 1 {
		t.Fatal("encoded more than once")
	}
}
func TestHeadResponseVariants(t *testing.T) {
	head := &Block{ID: "new", Height: 10, Parent: "prev"}
	window := []*Block{head, {ID: "prev", Height: 9}}
	a := newBlockResponses(head, window)
	b := newBlockResponses(&Block{ID: "reorg", Height: 10}, nil)
	get := func(out *blockResponses, path, tag string) *httptest.ResponseRecorder {
		req := httptest.NewRequest("GET", path, nil)
		req.Header.Set("If-None-Match", tag)
		w := httptest.NewRecorder()
		w.Header().Add("Vary", "Origin")
		out.serve(w, req)
		if strings.Join(w.Header().Values("Vary"), ",") != "Origin,Accept-Encoding" {
			t.Fatal("lost origin or encoding variation")
		}
		return w
	}
	if w := get(a, "/blocks/eth", a.tag); w.Code != http.StatusNotModified || w.Body.Len() != 0 {
		t.Fatal("unchanged head")
	}
	if !strings.Contains(get(a, "/blocks/eth?gasHistory=1", "").Body.String(), "gasHistory") {
		t.Fatal("missing history")
	}
	if strings.Contains(get(a, "/blocks/eth", "").Body.String(), "gasHistory") {
		t.Fatal("history leaked")
	}
	if w := get(b, "/blocks/eth", a.tag); w.Code != 200 || w.Header().Get("ETag") != `"reorg"` || !strings.Contains(w.Body.String(), "reorg") {
		t.Fatal("stale head")
	}
}
func TestPoolGeneration(t *testing.T) {
	b := newBook(false, &Snapshot{Pending: []Tx{{ID: "low", Fee: 1}, {ID: "high", Fee: 20}}}, 10)
	h := &poolHub{current: b, stream: true}
	_, a := h.deliveryLocked(0)
	_, same := h.deliveryLocked(9)
	if a == nil || a != same {
		t.Fatal("expected shared fallback")
	}
	h.stream = false
	_, offline := h.deliveryLocked(0)
	if offline == a || offline.sorted().Stream {
		t.Fatal("stale stream state")
	}
	b.begin()
	b.remove("low")
	diff, full := h.deliveryLocked(10)
	if diff == nil || full != nil || diff.Base != 10 || len(diff.Removed) != 1 {
		t.Fatal("lost delta")
	}
	_, next := h.deliveryLocked(0)
	if next == offline || next.sorted().Total != 1 {
		t.Fatal("stale full response")
	}
	raw, err := a.body.json()
	var initial Snapshot
	if err != nil || json.NewDecoder(bytes.NewReader(raw)).Decode(&initial) != nil || len(initial.Pending) != 2 || initial.Pending[0].ID != "high" || initial.At != 10 {
		t.Fatal("in-flight packet changed")
	}
	h = &poolHub{eth: true, head: &Block{ID: "one"}, current: newBook(true, &Snapshot{}, 10), local: newInventory()}
	_, one := h.deliveryLocked(0)
	h.head = &Block{ID: "two"}
	_, two := h.deliveryLocked(0)
	if one == two || two.sorted().HeadID != "two" {
		t.Fatal("stale ETH head")
	}
	h.local.waiting[entryKey{}] = Tx{}
	_, waiting := h.deliveryLocked(0)
	if waiting == two || waiting.sorted().Checking != 1 {
		t.Fatal("stale nonce checks")
	}
}
