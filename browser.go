package main

import (
	"net/http"
	"strings"
)

// Native clients may omit Origin. Browsers must match one complete entry.
// Do not reflect arbitrary hosts, opaque origins or duplicate headers.
func allowedOrigin(r *http.Request, configured string) bool {
	origins := r.Header.Values("Origin")
	if len(origins) == 0 || (len(origins) == 1 && origins[0] == "") {
		return true
	}
	if len(origins) != 1 || origins[0] == "null" {
		return false
	}
	for site := range strings.SplitSeq(configured, ",") {
		if origins[0] == strings.TrimSpace(site) {
			return true
		}
	}
	return false
}

// Browser clients may use explicitly listed frontend origins. Same-origin local
// development keeps the Vite proxy. Non-browser clients can still read the API.
func browserRelay(next http.Handler, origin string) http.Handler {
	if origin == "" {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Vary", "Origin")
		if !allowedOrigin(r, origin) {
			http.Error(w, "Unexpected browser origin", http.StatusForbidden)
			return
		}
		if from := r.Header.Get("Origin"); from != "" {
			w.Header().Set("Access-Control-Allow-Origin", from)
			w.Header().Set("Access-Control-Expose-Headers", "ETag, X-Registry-Revision")
			if r.Method == http.MethodOptions && r.Header.Get("Access-Control-Request-Method") == "GET" {
				w.Header().Set("Access-Control-Allow-Methods", "GET, HEAD")
				w.Header().Set("Access-Control-Allow-Headers", "If-None-Match")
				w.Header().Set("Access-Control-Max-Age", "7200")
				w.WriteHeader(http.StatusNoContent)
				return
			}
		}
		if r.Method != "GET" && r.Method != "HEAD" {
			http.Error(w, "Read-only relay", http.StatusMethodNotAllowed)
			return
		}
		next.ServeHTTP(w, r)
	})
}
