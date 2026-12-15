package repository

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

func TestGitCancellationStopsChildProcess(t *testing.T) {
	git := fixtureGit(t, `
(sleep 0.7; printf escaped > escaped; printf ignored) &
printf ready > ready
wait
`)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	finished := make(chan error, 1)
	go func() {
		_, err := git.Run(ctx, 32, "fixture")
		finished <- err
	}()
	for deadline := time.Now().Add(2 * time.Second); ; {
		if _, err := os.Stat(filepath.Join(git.Dir, "ready")); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("fixture subprocess did not start")
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-finished:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancellation lost: %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("subprocess kept command output pipe open after cancellation")
	}
	time.Sleep(750 * time.Millisecond)
	if _, err := os.Stat(filepath.Join(git.Dir, "escaped")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("child ran after cancellation: %v", err)
	}
}

func TestGitOverflowIsCapacityError(t *testing.T) {
	git := fixtureGit(t, "printf '123456789'")
	if out, err := git.Run(t.Context(), 4, "fixture"); !errors.Is(err, task.ErrCapacity) || out != nil {
		t.Fatalf("stdout overflow yielded %q and %v", out, err)
	}
	if out, err := git.Run(t.Context(), 9, "fixture"); err != nil || string(out) != "123456789" {
		t.Fatalf("stdout at exact limit yielded %q and %v", out, err)
	}
}

func fixtureGit(t *testing.T, program string) Git {
	t.Helper()
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "git"), []byte("#!/bin/sh\n"+program+"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", root+string(os.PathListSeparator)+os.Getenv("PATH"))
	return Git{Dir: root}
}
