package main

import (
	"bytes"
	"log/slog"
	"runtime/debug"
)

// buildVersion can be set by the release linker independently of Temporal's
// pinned worker deployment ID.
var buildVersion string

func binaryVersion() string {
	if buildVersion != "" {
		return buildVersion
	}
	if info, ok := debug.ReadBuildInfo(); ok {
		if info.Main.Version != "" && info.Main.Version != "(devel)" {
			return info.Main.Version
		}
		var revision string
		var modified bool
		for _, setting := range info.Settings {
			switch setting.Key {
			case "vcs.revision":
				revision = setting.Value
			case "vcs.modified":
				modified = setting.Value == "true"
			}
		}
		if revision != "" {
			if modified {
				return revision + "-dirty"
			}
			return revision
		}
	}
	return "development"
}

// The HTTP server can pass panic values, stack traces, and client addresses to
// ErrorLog. Retain only a fixed diagnostic event.
type httpErrorLog struct{ logger *slog.Logger }

func (l httpErrorLog) Write(message []byte) (int, error) {
	reason := "server_error"
	if bytes.HasPrefix(message, []byte("http: panic serving ")) {
		reason = "handler_panic"
	}
	l.logger.Error("http_server_diagnostic", "reason", reason)
	return len(message), nil
}
