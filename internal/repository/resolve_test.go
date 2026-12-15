package repository

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

func TestAdmissionPinsExactRevisionAcrossRefMovement(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	source := filepath.Join(root, "source")
	if err := os.Mkdir(source, 0700); err != nil {
		t.Fatal(err)
	}
	git := func(args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "git", args...)
		cmd.Dir = source
		cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("fixture git failed: %v: %s", err, out)
		}
		return strings.TrimSpace(string(out))
	}
	git("init", "-b", "main")
	git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "--allow-empty", "-m", "original")
	original := git("rev-parse", "HEAD")
	resolver := &Resolver{LocalRoot: root}
	snapshot, err := resolver.Resolve(t.Context(), "test", task.RepositoryInput{URL: source, Ref: "main"})
	if err != nil || snapshot.Revision != original {
		t.Fatalf("admission: %+v %v", snapshot, err)
	}
	git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "--allow-empty", "-m", "changed")
	if err := resolver.VerifyCommit(t.Context(), "test", snapshot, task.RepositoryCommit{Ref: "refs/heads/main", Commit: original}); err != nil {
		t.Fatalf("exact pinned commit is no longer verifiable: %v", err)
	}
	git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "tag", "-a", "reviewed", "-m", "reviewed", original)
	if err := resolver.VerifyCommit(t.Context(), "test", snapshot, task.RepositoryCommit{Ref: "refs/tags/reviewed", Commit: original}); err != nil {
		t.Fatalf("annotated tag commit did not verify: %v", err)
	}
	tree := git("rev-parse", "HEAD^{tree}")
	git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "tag", "-a", "tree", "-m", "not a commit", tree)
	if err := resolver.VerifyCommit(t.Context(), "test", snapshot, task.RepositoryCommit{Ref: "refs/tags/tree", Commit: tree}); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("annotated tag to a tree satisfied commit verification: %v", err)
	}
	if err := resolver.VerifyCommit(t.Context(), "test", snapshot, task.RepositoryCommit{Ref: "refs/heads/missing", Commit: original}); !errors.Is(err, task.ErrNotFound) {
		t.Fatalf("missing ref: %v", err)
	}
}

func TestRejectUnapprovedRepositorySources(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	if err := os.Symlink("/etc", filepath.Join(root, "escape")); err != nil {
		t.Fatal(err)
	}
	r := &Resolver{AllowedHosts: []string{"github.com"}, LocalRoot: root}
	for _, source := range []string{
		"/etc", root, filepath.Join(root, "escape"), "https://secret@github.com/owner/repo",
		"http://github.com/owner/repo", "https://127.0.0.1/repo", "ssh://github.com/repo", "ext::something",
		"https://github.com:443/owner/repo", "https://github.com/owner/repo?x", "https://github.com/owner/%2f",
		"https://github.com/owner/..", "https://github.com/owner/repo#branch",
	} {
		if _, err := r.source(source); err == nil {
			t.Errorf("accepted %s", source)
		}
	}
	for _, ref := range []string{"-main", "main:other", "refs/heads/../elsewhere", "HEAD~1", "main@{1}"} {
		if validRef(ref) {
			t.Errorf("accepted %s", ref)
		}
	}
	if _, err := r.source("https://github.com/owner/repo.git"); err != nil {
		t.Fatal(err)
	}
}
