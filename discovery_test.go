package main

import (
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestMetadata(t *testing.T) {
	id := "0x" + strings.Repeat("a", 40)
	yes := fmt.Sprintf("0x%064x", 1)
	no := fmt.Sprintf("0x%064x", 0)
	text := "0x" + fmt.Sprintf("%064x%064x", 32, 6) + "47617264656e" + strings.Repeat("0", 52)
	if contractText(text) != "Garden" || contractText("0x01") != "" || contractText(text[:100]) != "" {
		t.Fatal("unsafe text")
	}
	for _, v := range []struct {
		response int
		expect   string
	}{{3, "ERC-721"}, {4, "ERC-1155"}, {2, "contract"}} {
		// Responses may arrive in any order. A contract saying yes to every
		// interface must not be identified as a collection.
		entry, ok := metadata(id, []probeReply{{5, text}, {0, "0x6001"}, {1, yes}, {2, no}, {v.response, yes}})
		if !ok || entry.Name != "Garden" || entry.Category != v.expect {
			t.Fatal(entry)
		}
	}
	entry, ok := metadata(id, []probeReply{{0, "0x"}, {1, yes}, {2, no}, {3, yes}})
	if !ok || entry.Name != "" {
		t.Fatal("EOA mislabeled")
	}
}
func TestDetectedProjects(t *testing.T) {
	p := newProjectIndex()
	id := "0x" + strings.Repeat("1", 40)
	other := "0x" + strings.Repeat("2", 40)
	p.observe([]Tx{{To: id, Selector: "0xf242432a"}, {To: other, Selector: "0xaaaa1111", hint: "contract"}, {To: "bad", Selector: "0xaaaa1111"}}, 1)
	if p.pick(time.Now()) != "" {
		t.Fatal("no consumers")
	}
	w := httptest.NewRecorder()
	p.ServeHTTP(w, httptest.NewRequest("GET", "/", nil))
	var data struct {
		Entries   map[string]contract
		UpdatedAt int64
	}
	if json.Unmarshal(w.Body.Bytes(), &data) != nil || len(data.Entries) != 1 || data.Entries[other].Name == "" {
		t.Fatal(w.Body.String())
	}
	if p.pick(time.Now()) != id {
		t.Fatal("token selector not prioritized")
	}
	w = httptest.NewRecorder()
	p.ServeHTTP(w, httptest.NewRequest("GET", fmt.Sprintf("/?since=%d", data.UpdatedAt), nil))
	if w.Code != 304 {
		t.Fatal(w.Code)
	}
	p.observe([]Tx{{To: id, hint: "ERC-721"}}, 2)
	if p.seen[id].entry.Category != "ERC-721" || p.revision <= data.UpdatedAt {
		t.Fatal(p.seen)
	}
}
