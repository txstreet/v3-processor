package main

import "net/http"

// Browser clients may use one separately hosted frontend. Same-origin local
// development keeps the Vite proxy. Non-browser clients can still read the API.
func browserRelay(next http.Handler, origin string) http.Handler {
	if origin == "" {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Vary", "Origin")
		if from := r.Header.Get("Origin"); from != "" {
			if from != origin {
				http.Error(w, "Unexpected browser origin", http.StatusForbidden)
				return
			}
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Access-Control-Expose-Headers", "ETag")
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
