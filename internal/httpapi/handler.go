// Package httpapi exposes the namespaced task API.
package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

const (
	maxStartBody   = 64 << 10
	requestTimeout = 25 * time.Second
)

func newMux(ready func(context.Context) bool) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeHealth(w, http.StatusOK, "ok")
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if ready == nil || !ready(r.Context()) {
			writeHealth(w, http.StatusServiceUnavailable, "unavailable")
			return
		}
		writeHealth(w, http.StatusOK, "ok")
	})
	return mux
}

func writeHealth(w http.ResponseWriter, status int, state string) {
	writeJSON(w, status, struct {
		Status string `json:"status"`
	}{Status: state})
}

func secureHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		next.ServeHTTP(w, r)
	})
}

func writeServiceError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, task.ErrInvalid):
		writeError(w, http.StatusBadRequest, "invalid_request")
	case errors.Is(err, task.ErrNotFound):
		writeError(w, http.StatusNotFound, "not_found")
	case errors.Is(err, task.ErrConflict):
		writeError(w, http.StatusConflict, "idempotency_conflict")
	case errors.Is(err, task.ErrCapacity):
		writeError(w, http.StatusConflict, "capacity_exhausted")
	case errors.Is(err, task.ErrUnavailable), errors.Is(err, context.DeadlineExceeded):
		writeError(w, http.StatusServiceUnavailable, "unavailable")
	default:
		writeError(w, http.StatusInternalServerError, "internal_error")
	}
}

func writeError(w http.ResponseWriter, status int, code string) {
	if response, ok := w.(*requestResponse); ok {
		response.code = code
	}
	writeJSON(w, status, struct {
		Error string `json:"error"`
	}{Error: code})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	// Headers have been sent, so a write failure cannot become a separate response.
	_ = json.NewEncoder(w).Encode(value)
}
