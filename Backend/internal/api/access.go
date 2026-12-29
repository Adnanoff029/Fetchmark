package api

import (
	"crypto/subtle"
	"net/http"
	"slices"
	"strings"

	"github.com/Adnanoff029/Downloader/internal/api/handlers"
)

func protectAPI(next http.Handler, token, frontendOrigin string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Add("Vary", "Origin")

		origins := r.Header.Values("Origin")
		if len(origins) != 0 {
			if len(origins) != 1 || frontendOrigin == "" || origins[0] != frontendOrigin {
				handlers.WriteError(w, http.StatusForbidden, "origin_not_allowed", "Origin is not allowed")
				return
			}
			w.Header().Set("Access-Control-Allow-Origin", frontendOrigin)
			if r.Method == http.MethodOptions && r.Header.Get("Access-Control-Request-Method") != "" {
				next.ServeHTTP(w, r)
				return
			}
		}

		if !validBearer(r.Header.Values("Authorization"), token) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			handlers.WriteError(w, http.StatusUnauthorized, "unauthorized", "A valid bearer token is required")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func validBearer(headers []string, token string) bool {
	if token == "" || len(headers) != 1 {
		return false
	}
	scheme, value, ok := strings.Cut(headers[0], " ")
	return ok && strings.EqualFold(scheme, "Bearer") &&
		subtle.ConstantTimeCompare([]byte(strings.TrimLeft(value, " ")), []byte(token)) == 1
}

func preflight(headers string, methods ...string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Vary", "Access-Control-Request-Method")
		method := r.Header.Get("Access-Control-Request-Method")
		if !slices.Contains(methods, method) {
			handlers.WriteError(w, http.StatusForbidden, "method_not_allowed", "Request method is not allowed")
			return
		}
		w.Header().Set("Access-Control-Allow-Methods", strings.Join(methods, ", "))
		w.Header().Set("Access-Control-Allow-Headers", headers)
		w.WriteHeader(http.StatusNoContent)
	}
}
