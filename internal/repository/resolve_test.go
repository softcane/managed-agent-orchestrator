package repository

import (
	"errors"
	"fmt"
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

func TestCrowdedRemoteRefs(t *testing.T) {
	t.Parallel()
	for _, format := range []string{"sha1", "sha256"} {
		t.Run(format, func(t *testing.T) {
			root := t.TempDir()
			source := filepath.Join(root, "origin")
			git := func(input string, args ...string) string {
				t.Helper()
				cmd := exec.CommandContext(t.Context(), "git", args...)
				cmd.Dir = root
				cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1")
				cmd.Stdin = strings.NewReader(input)
				out, err := cmd.CombinedOutput()
				if err != nil {
					t.Fatalf("fixture %s: %v: %s", args[0], err, out)
				}
				return strings.TrimSpace(string(out))
			}
			git("", "init", "--object-format="+format, "-b", "main", source)
			commit := func(message string) string {
				git("", "-C", source, "-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "--allow-empty", "-m", message)
				return git("", "-C", source, "rev-parse", "HEAD")
			}
			other, target := commit("unrelated"), commit("target")
			git("", "-C", source, "tag", "stable", target)
			var refs strings.Builder
			for i := range 80 {
				for _, suffix := range []string{"main", "refs/heads/main", "refs/tags/stable", "HEAD"} {
					fmt.Fprintf(&refs, "create refs/heads/old/%d/%s %s\n", i, suffix, other)
				}
			}
			git(refs.String(), "-C", source, "update-ref", "--stdin")
			resolver := Resolver{LocalRoot: root}
			check := func(ref string) {
				t.Helper()
				got, err := resolver.Resolve(t.Context(), "test", task.RepositoryInput{URL: source, Ref: ref})
				if err != nil || got.Revision != target {
					t.Errorf("resolve %q returned %q, %v, want %q", ref, got.Revision, err, target)
				}
			}
			for _, ref := range []string{"main", "HEAD", "refs/heads/main", "stable", "refs/tags/stable"} {
				check(ref)
			}
			snapshot := task.RepositorySnapshot{URL: source, Revision: target}
			for _, ref := range []string{"refs/heads/main", "refs/tags/stable"} {
				if err := resolver.VerifyCommit(t.Context(), "test", snapshot, task.RepositoryCommit{Ref: ref, Commit: target}); err != nil {
					t.Errorf("verify %q: %v", ref, err)
				}
			}
			// Git fetch can expand refs/heads/x to refs/heads/refs/heads/x.
			// Neither admission nor delivery may accept that different branch.
			git("", "-C", source, "branch", "refs/heads/main", other)
			git("", "-C", source, "switch", "--detach")
			git("", "-C", source, "branch", "-D", "main")
			const missing = "refs/heads/main"
			if _, err := resolver.Resolve(t.Context(), "test", task.RepositoryInput{URL: source, Ref: missing}); !errors.Is(err, task.ErrNotFound) {
				t.Errorf("missing qualified branch admission: %v", err)
			}
			if err := resolver.VerifyCommit(t.Context(), "test", snapshot, task.RepositoryCommit{Ref: missing, Commit: other}); !errors.Is(err, task.ErrNotFound) {
				t.Errorf("missing qualified branch delivery: %v", err)
			}
			git("", "-C", source, "branch", "main", target)
			git("", "-C", source, "symbolic-ref", "HEAD", "refs/heads/unborn")
			check("heads/main")
			check("tags/stable")
		})
	}
}

func TestRefAdvertisementHandlesSplitAndOversizedLines(t *testing.T) {
	const ref = "refs/heads/main"
	other, target := strings.Repeat("a", 40), strings.Repeat("b", 40)
	output := refAdvertisement{exact: ref}
	for _, chunk := range []string{
		other + "\t" + strings.Repeat("x", len(output.line)),
		other + "\t" + ref + "\n" + other + "\trefs/heads/old/" + ref + "\n" + target[:3],
		target[3:] + "\trefs/heads/",
		"main\n",
	} {
		if n, err := output.Write([]byte(chunk)); err != nil || n != len(chunk) {
			t.Fatalf("short write %d/%d, err=%v", n, len(chunk), err)
		}
	}
	if output.id != target {
		t.Fatalf("selected object %q, want %q", output.id, target)
	}
}
