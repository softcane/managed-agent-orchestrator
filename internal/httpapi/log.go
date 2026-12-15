package httpapi

import (
	"log/slog"
	"net/http"

	"github.com/softcane/managed-agent-orchestrator/internal/telemetry"
)

type requestResponse struct {
	http.ResponseWriter
	status int
	code   string
	taskID string
}

func (w *requestResponse) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *requestResponse) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
	}
	w.ResponseWriter.WriteHeader(status)
}

func (h *durableHandler) logFailure(r *http.Request, response *requestResponse) {
	if response.status < http.StatusBadRequest {
		return
	}
	attrs := telemetry.TaskAttrs(h.namespace, response.taskID)
	attrs = append(attrs, slog.String("route", r.Pattern), slog.Int("status", response.status))
	if response.code != "" {
		attrs = append(attrs, slog.String("reason", response.code))
	}
	level := slog.LevelInfo
	if response.status >= http.StatusInternalServerError {
		level = slog.LevelWarn
	}
	telemetry.LogAttrs(r.Context(), h.logger, level, "http_request_failed", attrs...)
}
