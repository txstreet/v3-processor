package main

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

//go:embed projects.json
var bundledProjects []byte

type reviewedProject struct {
	ID      string `json:"id"`
	Address string `json:"address"`
	Name    string `json:"name"`
	Site    string `json:"site"`
	Note    string `json:"note"`
	Icon    string `json:"icon"`
	Color   *int   `json:"color"`
}

type review struct {
	Version  int                 `json:"version"`
	Chain    int                 `json:"chainId"`
	Revision int64               `json:"revision"`
	Entries  map[string]contract `json:"entries"`
	Projects []reviewedProject   `json:"projects"`
}

var projectID = regexp.MustCompile("^[a-z][a-z0-9-]{0,47}$")

func validText(s string, n int) bool {
	return strings.TrimSpace(s) != "" && utf8.RuneCountInString(s) <= n && strings.IndexFunc(s, func(r rune) bool { return r < 32 || r == 127 }) < 0
}
func decodeReview(body []byte) (*review, error) {
	var d review
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if len(body) > 1<<20 || decoder.Decode(&d) != nil || decoder.Decode(new(any)) != io.EOF || d.Version != 1 || d.Chain != 1 || d.Revision < 1 || d.Revision > 9007199254740991 || len(d.Projects) == 0 || len(d.Projects) > 4096 {
		return nil, fmt.Errorf("invalid registry envelope")
	}
	ids := map[string]bool{}
	for _, p := range d.Projects {
		u, err := url.Parse(p.Site)
		if err != nil || !strings.HasPrefix(p.Site, "https://") || !validText(p.Site, 512) || u.User != nil || u.Port() != "" || !strings.Contains(u.Hostname(), ".") || ids[p.ID] || !projectID.MatchString(p.ID) || d.Entries[p.Address].House != p.ID || !validText(p.Name, 80) || !validText(p.Note, 512) || p.Color == nil || *p.Color < 0 || *p.Color > 0xffffff || utf8.RuneCountInString(p.Icon) > 8 {
			return nil, fmt.Errorf("invalid project")
		}
		ids[p.ID] = true
	}
	for addr, c := range d.Entries {
		if !addressPattern.MatchString(addr) || !ids[c.House] || !validText(c.Name, 96) || !validText(c.Source, 96) || !validText(c.Category, 40) || c.Decimals != nil || (c.LogoURI != "" && logoURI(c.LogoURI) == "") {
			return nil, fmt.Errorf("invalid contract")
		}
	}
	return &d, nil
}

// A single writer swaps the snapshot and discovery index together. No HTTP
// writer, request-selected filename or upstream token metadata can edit it.
type reviewStore struct {
	sync.Mutex
	path      string
	nextCheck time.Time
	info      os.FileInfo
	current   *review
	payload   []byte
	tokens    []token
	index     *projectIndex
	updated   int64
}

func newReviewStore(path string, index *projectIndex) *reviewStore {
	body := fmt.Appendf(nil, `{"version":1,"chainId":1,"revision":1,"entries":%s,"projects":%s}`, curated, bundledProjects)
	d, err := decodeReview(body)
	if err != nil {
		panic(err)
	}
	return &reviewStore{path: path, index: index, current: d, payload: body}
}
func (s *reviewStore) merge() {
	entries := mergeTokens(s.current.Entries, s.tokens)
	s.index.Lock()
	s.index.known = entries
	s.index.Unlock()
	s.updated = max(s.updated+1, time.Now().UnixMilli())
}
func (s *reviewStore) snapshot() (*review, []byte) {
	s.Lock()
	defer s.Unlock()
	if time.Now().After(s.nextCheck) {
		s.nextCheck = time.Now().Add(time.Second)
		if info, err := os.Stat(s.path); err == nil && info.Mode().IsRegular() && info.Size() <= 1<<20 && (s.info == nil || !os.SameFile(info, s.info) || info.ModTime() != s.info.ModTime()) {
			if b, err := os.ReadFile(s.path); err == nil {
				s.info = info
				if d, err := decodeReview(b); err == nil && d.Revision > s.current.Revision {
					s.current, s.payload = d, b
					s.merge()
				}
			}
		}
	}
	return s.current, s.payload
}
func (s *reviewStore) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	d, body := s.snapshot()
	tag := fmt.Sprintf(`"%d"`, d.Revision)
	w.Header().Set("ETag", tag)
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Content-Type", "application/json")
	if r.Header.Get("If-None-Match") == tag {
		w.WriteHeader(304)
		return
	}
	w.Write(body)
}
