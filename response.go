package main

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"sync"

	"github.com/gorilla/websocket"
)

// A response lives only as long as its immutable generation. No viewer,
// address, request header or arbitrary cursor is used as a cache key.
type wireResponse struct {
	json  func() ([]byte, error)
	gzip  func() ([]byte, error)
	frame func() (*websocket.PreparedMessage, error)
}

func newWireResponse(value func() any) *wireResponse {
	raw := sync.OnceValues(func() ([]byte, error) {
		data, err := json.Marshal(value())
		if err != nil {
			return nil, err
		}
		return append(data, '\n'), nil
	})
	return &wireResponse{
		json: raw,
		gzip: sync.OnceValues(func() ([]byte, error) {
			data, err := raw()
			if err != nil {
				return nil, err
			}
			var buf bytes.Buffer
			z, err := gzip.NewWriterLevel(&buf, 4)
			if err != nil {
				return nil, err
			}
			if _, err = z.Write(data); err != nil {
				return nil, err
			}
			if err = z.Close(); err != nil {
				return nil, err
			}
			return buf.Bytes(), nil
		}),
		frame: sync.OnceValues(func() (*websocket.PreparedMessage, error) {
			data, err := raw()
			if err != nil {
				return nil, err
			}
			return websocket.NewPreparedMessage(websocket.TextMessage, data)
		}),
	}
}

// Prefer explicit gzip support. An absent header, unknown coding or
// malformed quality value falls back to identity.
func acceptsGzip(h http.Header) bool {
	for _, line := range h.Values("Accept-Encoding") {
		for item := range strings.SplitSeq(line, ",") {
			name, params, ok := strings.Cut(item, ";")
			if !strings.EqualFold(strings.TrimSpace(name), "gzip") {
				continue
			}
			if !ok {
				return true
			}
			k, v, found := strings.Cut(params, "=")
			q, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
			return found && strings.EqualFold(strings.TrimSpace(k), "q") && err == nil && q > 0 && q <= 1
		}
	}
	return false
}

func (out *wireResponse) serve(w http.ResponseWriter, r *http.Request) {
	encode := out.json
	compressed := acceptsGzip(r.Header)
	if compressed {
		encode = out.gzip
	}
	data, err := encode()
	if err != nil {
		http.Error(w, "Encoding unavailable", http.StatusInternalServerError)
		return
	}
	if compressed {
		w.Header().Set("Content-Encoding", "gzip")
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	if r.Method != http.MethodHead {
		w.Write(data)
	}
}

type blockResponses struct {
	tag            string
	plain, history *wireResponse
}

func newBlockResponses(b *Block, window []*Block) *blockResponses {
	plain := newWireResponse(func() any { return b })
	res := &blockResponses{tag: strconv.Quote(b.ID), plain: plain, history: plain}
	if len(window) > 1 && window[0].ID == b.ID {
		res.history = newWireResponse(func() any {
			return struct {
				*Block
				History []gasHistoryBlock `json:"gasHistory,omitempty"`
			}{b, gasHistory(window)}
		})
	}
	return res
}

func (out *blockResponses) serve(w http.ResponseWriter, r *http.Request) {
	w.Header().Add("Vary", "Accept-Encoding")
	w.Header().Set("ETag", out.tag)
	if r.Header.Get("If-None-Match") == out.tag {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	body := out.plain
	if out.history != body && r.URL.Query().Get("gasHistory") == "1" {
		body = out.history
	}
	body.serve(w, r)
}
