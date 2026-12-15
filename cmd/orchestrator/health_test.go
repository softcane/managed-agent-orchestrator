package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/temporalpayload"
)

func TestReadinessTransitions(t *testing.T) {
	t.Parallel()

	const rawDependencyError = "postgres://fixture-password@private-orchestrator.example"
	var logs bytes.Buffer
	lifecycle, cancel := context.WithCancel(t.Context())
	defer cancel()
	workerFailed := make(chan struct{})
	var temporalErr error
	storageOK := true
	health := &readiness{
		lifecycle: lifecycle, logger: slog.New(slog.NewJSONHandler(&logs, nil)),
		workerFailed: workerFailed,
		temporal:     func(context.Context) error { return temporalErr },
		storage:      func(context.Context) bool { return storageOK },
	}
	if health.ready(t.Context()) {
		t.Fatal("readiness succeeded before a dependency probe")
	}
	health.check(t.Context())
	if !health.ready(t.Context()) {
		t.Fatal("healthy dependencies did not become ready")
	}
	temporalErr = errors.New(rawDependencyError)
	health.check(t.Context())
	health.check(t.Context())
	if health.ready(t.Context()) {
		t.Fatal("unavailable Temporal remained ready")
	}
	temporalErr = nil
	storageOK = false
	health.check(t.Context())
	if health.ready(t.Context()) {
		t.Fatal("unavailable storage remained ready")
	}
	storageOK = true
	health.check(t.Context())
	if !health.ready(t.Context()) {
		t.Fatal("dependency recovery did not restore readiness")
	}
	health.status.Store(&readinessStatus{checkedAt: time.Now().Add(-2 * readinessMaxAge)})
	if health.ready(t.Context()) {
		t.Fatal("stale storage probe remained ready")
	}
	health.check(t.Context())
	close(workerFailed)
	if health.ready(t.Context()) {
		t.Fatal("fatal worker shutdown remained ready")
	}
	if strings.Contains(logs.String(), rawDependencyError) ||
		strings.Count(logs.String(), `"reason":"temporal_unavailable"`) != 1 ||
		strings.Count(logs.String(), `"status":"ready"`) != 2 {
		t.Fatalf("unexpected readiness diagnostics: %s", logs.String())
	}
}

func TestReadinessDraining(t *testing.T) {
	t.Parallel()
	lifecycle, cancel := context.WithCancel(t.Context())
	defer cancel()
	health := &readiness{lifecycle: lifecycle}
	health.status.Store(&readinessStatus{checkedAt: time.Now()})
	if !health.ready(t.Context()) {
		t.Fatal("healthy readiness fixture did not start ready")
	}
	cancel()
	if health.ready(t.Context()) {
		t.Fatal("draining process remained ready")
	}
}

func TestReadinessShutdownDoesNotWaitForBlockedStorage(t *testing.T) {
	t.Parallel()
	lifecycle, cancel := context.WithCancel(t.Context())
	defer cancel()
	started := make(chan struct{})
	release := make(chan struct{})
	released := make(chan struct{})
	defer close(release)
	health := &readiness{
		lifecycle: lifecycle, logger: slog.New(slog.DiscardHandler),
		temporal: func(context.Context) error { return nil },
		storage: func(context.Context) bool {
			close(started)
			<-release
			close(released)
			return true
		},
	}
	stopped := make(chan error, 1)
	go func() { stopped <- health.run(lifecycle) }()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("storage probe did not start")
	}
	cancel()
	select {
	case err := <-stopped:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("monitor shutdown error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("readiness monitor waited for blocked storage")
	}
	select {
	case <-released:
		t.Fatal("storage probe was released before readiness monitor exited")
	default:
	}
}

func TestStorageProbeChecksAndRemovesFiles(t *testing.T) {
	t.Parallel()

	artifactRoot := t.TempDir()
	if _, err := temporalpayload.NewArchive(make([]byte, 32), artifactRoot); err != nil {
		t.Fatal(err)
	}
	if !probeStorage(t.Context(), artifactRoot) {
		t.Fatal("healthy volumes failed the probe")
	}
	for root, dirs := range map[string][]string{
		artifactRoot: {"objects", "named", "payloads"},
	} {
		for _, dir := range dirs {
			path := filepath.Join(root, dir)
			files, err := os.ReadDir(path)
			if err != nil || len(files) != 0 {
				t.Fatalf("probe retained temporary files: %v, %v", files, err)
			}
		}
	}
	index := filepath.Join(artifactRoot, "payloads")
	if err := os.Remove(index); err != nil {
		t.Fatal(err)
	}
	if probeStorage(t.Context(), artifactRoot) {
		t.Fatal("readiness accepted missing payload index")
	}
	if err := os.Mkdir(index, 0o700); err != nil {
		t.Fatal(err)
	}
	named := filepath.Join(artifactRoot, "named")
	if err := os.Remove(named); err != nil {
		t.Fatal(err)
	}
	if probeStorage(t.Context(), artifactRoot) {
		t.Fatal("missing archive directory passed the probe")
	}
	if err := os.Mkdir(named, 0o700); err != nil {
		t.Fatal(err)
	}
	if !probeStorage(t.Context(), artifactRoot) {
		t.Fatal("restored archive directory failed the probe")
	}
}
