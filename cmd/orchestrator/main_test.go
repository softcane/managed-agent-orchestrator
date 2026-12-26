package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestRunRequiresExplicitExecution(t *testing.T) {
	t.Parallel()
	for _, args := range [][]string{nil, {"--help"}} {
		err := run(t.Context(), args, io.Discard, func(string) string {
			t.Fatal("credential access before explicit opt-in")
			return ""
		})
		if len(args) == 0 && (err == nil || !strings.Contains(err.Error(), "--enable-provider-execution")) {
			t.Fatalf("expected execution opt-in error, got %v", err)
		}
		if len(args) > 0 && !errors.Is(err, flag.ErrHelp) {
			t.Fatalf("expected help, got %v", err)
		}
	}
}

func TestParseOptions(t *testing.T) {
	t.Parallel()
	required := []string{
		"--enable-provider-execution", "--namespace=example",
		"--providers-config=example.json",
	}
	tests := []struct {
		name string
		flag string
		ok   bool
	}{
		{"default loopback listener", "", true},
		{"matching build", "--temporal-build=" + binaryVersion(), true},
		{"different build", "--temporal-build=other-" + binaryVersion(), false},
		{"IPv6 loopback listener", "--listen=[::1]:8080", true},
		{"active task observation interval", "--reconcile-interval=250ms", true},
		{"invalid observation interval", "--reconcile-interval=0", false},
		{"wildcard listener", "--listen=:8080", false},
		{"remote HTTP provider", "--provider-base-url=http://remote.example", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			args := append([]string(nil), required...)
			if tt.flag != "" {
				args = append(args, tt.flag)
			}
			opts, err := parseOptions(args, io.Discard)
			if (err == nil) != tt.ok {
				t.Fatalf("parse error = %v, success wanted: %t", err, tt.ok)
			}
			if tt.flag == "--reconcile-interval=250ms" && opts.reconcileInterval != 250*time.Millisecond {
				t.Fatal("observation interval was not retained")
			}
			if tt.ok && opts.providersConfig != "example.json" {
				t.Fatal("providers configuration path was not retained")
			}
			if tt.flag == "" && opts.listen != "127.0.0.1:8080" {
				t.Fatalf("default listener = %q", opts.listen)
			}
		})
	}
}

func TestVersionRequiresNoConfiguration(t *testing.T) {
	t.Parallel()
	var output bytes.Buffer
	if err := run(t.Context(), []string{"--version"}, &output, func(string) string {
		t.Fatal("version accessed execution credentials")
		return ""
	}); err != nil {
		t.Fatal(err)
	}
	if output.String() != binaryVersion()+"\n" {
		t.Fatalf("version output = %q", output.String())
	}
}

func TestNonLoopbackListenerRequiresExplicitOptIn(t *testing.T) {
	t.Parallel()
	required := []string{"--enable-provider-execution", "--namespace=example", "--providers-config=example.json"}
	for _, listen := range []string{"0.0.0.0:8080", "[::]:8080", "10.0.0.5:8443"} {
		t.Run(listen, func(t *testing.T) {
			t.Parallel()
			args := append(append([]string(nil), required...), "--listen="+listen)
			if _, err := parseOptions(args, io.Discard); err == nil {
				t.Fatal("accepted a non-loopback address without opt-in")
			}
			opts, err := parseOptions(append(args, "--allow-non-loopback"), io.Discard)
			if err != nil || opts.listen != listen {
				t.Fatalf("opt-in address = %q, error = %v", opts.listen, err)
			}
		})
	}
	for _, listen := range []string{"localhost:8080", ":8080", "127.0.0.1:bogus", "127.0.0.1:65536"} {
		t.Run(listen, func(t *testing.T) {
			t.Parallel()
			args := append(append([]string(nil), required...), "--listen="+listen, "--allow-non-loopback")
			if _, err := parseOptions(args, io.Discard); err == nil {
				t.Fatal("accepted a malformed listener address")
			}
		})
	}
}

func TestServeWaitsForWorkerOnShutdown(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	started := make(chan struct{})
	finished := make(chan struct{})
	stopped := make(chan error, 1)
	opts := options{listen: "127.0.0.1:0"}
	go func() {
		stopped <- serve(ctx, opts, http.NotFoundHandler(), slog.New(slog.DiscardHandler), func(workerCtx context.Context) error {
			close(started)
			<-workerCtx.Done()
			close(finished)
			return workerCtx.Err()
		})
	}()
	select {
	case <-started:
		cancel()
	case err := <-stopped:
		t.Fatalf("server stopped before worker startup: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not start")
	}
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("server did not stop after cancellation")
	}
	select {
	case <-finished:
	default:
		t.Fatal("server returned before worker exit")
	}
}

func TestRunValidatesProviderFileBeforeCredentialAccess(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "providers.json")
	if err := os.WriteFile(path, []byte(`{"accounts":[{"provider":"unknown"}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	getenv := func(string) string {
		t.Fatal("credential access occurred before configuration validation")
		return ""
	}
	if err := run(t.Context(), []string{"--namespace", "example", "--providers-config", path}, io.Discard, getenv); err == nil ||
		!strings.Contains(err.Error(), "--enable-provider-execution") {
		t.Fatalf("expected explicit provider opt-in, got %v", err)
	}
	err := run(t.Context(), []string{"--enable-provider-execution", "--namespace", "example", "--providers-config", path},
		io.Discard, getenv)
	if err == nil || err.Error() != "orchestrator: invalid providers configuration" {
		t.Fatalf("unexpected provider configuration error: %v", err)
	}
}
