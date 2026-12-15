package main

import (
	"context"
	"crypto/rand"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

const (
	readinessInterval = 5 * time.Second
	readinessTimeout  = 2 * time.Second
	readinessMaxAge   = 2*readinessInterval + readinessTimeout
)

type readiness struct {
	lifecycle    context.Context
	logger       *slog.Logger
	workerFailed <-chan struct{}
	temporal     func(context.Context) error
	storage      func(context.Context) bool
	status       atomic.Pointer[readinessStatus]
}

type readinessStatus struct {
	checkedAt time.Time
	reason    string
}

func (r *readiness) ready(ctx context.Context) bool {
	if r.lifecycle.Err() != nil || ctx.Err() != nil {
		return false
	}
	select {
	case <-r.workerFailed:
		return false
	default:
	}
	status := r.status.Load()
	return status != nil && status.reason == "" && time.Since(status.checkedAt) <= readinessMaxAge
}

func (r *readiness) run(ctx context.Context) error {
	probeCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	// A mounted filesystem may block inside a kernel call after the probe
	// context is canceled. Run one probe loop and never wait for a blocked
	// syscall during shutdown. The cached readiness expires while it blocks.
	go r.probe(probeCtx)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-r.workerFailed:
		return task.ErrUnavailable
	}
}

func (r *readiness) probe(ctx context.Context) {
	ticker := time.NewTicker(readinessInterval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		r.check(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (r *readiness) check(ctx context.Context) {
	probe, cancel := context.WithTimeout(ctx, readinessTimeout)
	defer cancel()
	var reason string
	if err := r.temporal(probe); err != nil {
		reason = "temporal_unavailable"
	} else if !r.storage(probe) || probe.Err() != nil {
		reason = "storage_unavailable"
	}
	if ctx.Err() != nil {
		return
	}

	previous := r.status.Swap(&readinessStatus{checkedAt: time.Now(), reason: reason})
	if previous != nil && previous.reason == reason {
		return
	}
	if reason != "" {
		r.logger.WarnContext(ctx, "readiness_changed", "status", "unavailable", "reason", reason)
		return
	}
	r.logger.InfoContext(ctx, "readiness_changed", "status", "ready")
}

// probeStorage exercises the same hard-link publication patterns as the
// encrypted archive store. Every path is confined to its volume root.
func probeStorage(ctx context.Context, artifactRoot string) bool {
	return probeStorageRoot(ctx, artifactRoot, "payloads", "objects", "named", "payloads")
}

func probeStorageRoot(ctx context.Context, path, staging string, dirs ...string) bool {
	root, err := os.OpenRoot(path)
	if err != nil {
		return false
	}
	defer func() { _ = root.Close() }()
	if staging != "" && !isStorageDirectory(root, staging) {
		return false
	}
	for _, dir := range dirs {
		if ctx.Err() != nil || !isStorageDirectory(root, dir) {
			return false
		}
		from := dir
		if staging != "" {
			from = staging
		}
		if !probeLink(root, from, dir) {
			return false
		}
	}
	return true
}

func isStorageDirectory(root *os.Root, name string) bool {
	info, err := root.Lstat(name)
	return err == nil && info.IsDir()
}

func probeLink(root *os.Root, from, to string) (ok bool) {
	const content = "1"
	probeID := ".readiness-" + rand.Text()
	source := filepath.Join(from, probeID)
	target := filepath.Join(to, probeID+"-linked")
	file, err := root.OpenFile(source, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return false
	}
	defer func() { ok = root.Remove(source) == nil && ok }()
	_, writeErr := file.WriteString(content)
	syncErr := file.Sync()
	closeErr := file.Close()
	if writeErr != nil || syncErr != nil || closeErr != nil {
		return false
	}
	if err := root.Link(source, target); err != nil {
		return false
	}
	defer func() { ok = root.Remove(target) == nil && ok }()

	readback, err := root.Open(target)
	if err != nil {
		return false
	}
	data, readErr := io.ReadAll(io.LimitReader(readback, int64(len(content)+1)))
	closeErr = readback.Close()
	return readErr == nil && closeErr == nil && string(data) == content
}
