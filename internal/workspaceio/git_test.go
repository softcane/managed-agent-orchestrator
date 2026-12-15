package workspaceio

import (
	"context"
	"crypto/rand"
	"encoding/pem"
	"errors"
	"io"
	"net/http"
	"net/http/cgi"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/repository"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

func TestNativeGitCheckoutPushAndRecovery(t *testing.T) {
	const token = "private-test-token"
	const branch = "tasks/work/dev"
	projectRoot := t.TempDir()
	owner := filepath.Join(projectRoot, "team")
	if err := os.Mkdir(owner, 0700); err != nil {
		t.Fatal(err)
	}
	remote := filepath.Join(owner, "app.git")
	gitCommand(t, owner, "init", "--bare", "-b", "main", remote)
	gitCommand(t, remote, "config", "http.receivepack", "true")
	gitCommand(t, remote, "config", "uploadpack.allowFilter", "true")
	seed := t.TempDir()
	gitCommand(t, seed, "init", "-b", "main")
	baseline := commitWorktree(t, seed)
	gitCommand(t, seed, "push", remote, "main")
	backend := &cgi.Handler{Path: filepath.Join(gitCommand(t, seed, "--exec-path"), "git-http-backend"),
		Env: []string{"GIT_PROJECT_ROOT=" + projectRoot, "GIT_HTTP_EXPORT_ALL=1"}}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, password, ok := r.BasicAuth()
		if !ok || user != "x-access-token" || password != token || !strings.HasPrefix(r.URL.Path, "/team/app.git/") {
			w.Header().Set("WWW-Authenticate", `Basic realm="Git fixture"`)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		backend.ServeHTTP(w, r)
	}))
	defer server.Close()
	temp := t.TempDir()
	ca := filepath.Join(temp, "git-ca.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GIT_SSL_CAINFO", ca)
	t.Setenv("GIT_TERMINAL_PROMPT", "0")
	source := server.URL + "/team/app.git"
	parsed, err := url.Parse(source)
	if err != nil {
		t.Fatal(err)
	}
	credentialsDirectory := t.TempDir()
	tokenFile := filepath.Join(credentialsDirectory, "app")
	if err := os.WriteFile(tokenFile, []byte(token), 0600); err != nil {
		t.Fatal(err)
	}
	ref := task.SecretReference{Name: "app-auth", Key: "token"}
	resolver := &repository.Resolver{AllowedHosts: []string{parsed.Host}, CAFile: ca, Credential: func(_ context.Context, namespace string, got task.SecretReference) (string, error) {
		if namespace != "fixture" || got != ref {
			return "", task.ErrInvalid
		}
		return token, nil
	}}
	snapshot, err := resolver.Resolve(t.Context(), "fixture", task.RepositoryInput{URL: source, Ref: "main", Access: task.RepositoryWrite, CredentialRef: &ref})
	if err != nil || snapshot.Revision != baseline {
		t.Fatalf("resolve exact baseline: %+v %v", snapshot, err)
	}
	checkouts := map[string]task.RepositoryCheckout{"app": {URL: source, BaseCommit: baseline, BaseRef: "main", Branch: branch, Access: task.RepositoryWrite, CredentialRef: &ref}}
	workspace := t.TempDir()
	if err := Bootstrap(t.Context(), workspace, credentialsDirectory, checkouts, false); err != nil {
		t.Fatal(err)
	}
	repo := filepath.Join(workspace, "repos", "app")
	if got := gitCommand(t, repo, "remote", "get-url", "origin"); got != source {
		t.Fatalf("origin=%q", got)
	}
	pager := exec.CommandContext(t.Context(), "git", "var", "GIT_PAGER")
	pager.Dir = repo
	pager.Env = []string{"GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1", "PAGER=interactive-pager"}
	if got, err := pager.Output(); err != nil || strings.TrimSpace(string(got)) != "cat" {
		t.Fatalf("expected noninteractive Git output, pager=%q, err=%v", got, err)
	}
	cfg := gitCommand(t, repo, "config", "--local", "--list")
	if strings.Contains(cfg, token) || !strings.Contains(cfg, "credential.usehttppath=true") {
		t.Fatalf("unexpected generated Git configuration")
	}
	// The local test machine does not install mao-workspace into /usr/local/bin.
	// Use a file-backed Git helper during local native pushes.
	helper := filepath.Join(temp, "git-credential-test")
	if err := os.WriteFile(helper, []byte("#!/bin/sh\n[ \"$1\" = get ] || exit 0\nprintf 'username=x-access-token\\npassword='\ncat \"$MAO_FIXTURE_TOKEN_FILE\"\nprintf '\\n\\n'\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MAO_FIXTURE_TOKEN_FILE", tokenFile)
	gitCommand(t, repo, "config", "--replace-all", "credential.helper", helper)
	first := commitWorktree(t, repo)
	gitCommand(t, repo, "push")
	second := commitWorktree(t, repo)
	gitCommand(t, repo, "push")
	gitCommand(t, repo, "pull", "--ff-only")
	if got, err := CurrentCommit(t.Context(), workspace, "app", checkouts); err != nil || got != second {
		t.Fatalf("inspect=%q, %v", got, err)
	}
	if err := resolver.VerifyCommit(t.Context(), "fixture", snapshot, task.RepositoryCommit{Ref: "refs/heads/" + branch, Commit: first}); err != nil {
		t.Fatalf("remote advancement invalidated prior commit: %v", err)
	}
	if err := resolver.VerifyCommit(t.Context(), "fixture", snapshot, task.RepositoryCommit{Ref: "refs/heads/main", Commit: first}); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("off-ref commit verification=%v", err)
	}
	dirty := filepath.Join(repo, "dirty")
	if err := os.WriteFile(dirty, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := CurrentCommit(t.Context(), workspace, "app", checkouts); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("dirty inspection=%v", err)
	}
	if err := Bootstrap(t.Context(), workspace, credentialsDirectory, checkouts, true); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(dirty); err != nil || string(got) != "keep" {
		t.Fatalf("dirty content lost: %v", err)
	}
	if got := gitCommand(t, repo, "config", "--get", "credential.helper"); got != helper {
		t.Fatal("existing Git config changed")
	}
	if err := os.RemoveAll(workspace); err != nil {
		t.Fatal(err)
	}
	if err := Bootstrap(t.Context(), workspace, credentialsDirectory, checkouts, true); err != nil {
		t.Fatal(err)
	}
	if got, err := CurrentCommit(t.Context(), workspace, "app", checkouts); err != nil || got != second {
		t.Fatalf("replacement inspect=%q, %v", got, err)
	}
	pristine := t.TempDir()
	if err := Bootstrap(t.Context(), pristine, credentialsDirectory, checkouts, false); err != nil {
		t.Fatal(err)
	}
	if got, err := CurrentCommit(t.Context(), pristine, "app", checkouts); err != nil || got != baseline {
		t.Fatalf("fresh clone=%q, %v", got, err)
	}
}

func TestCredentialReadsOnlyForExactGitURL(t *testing.T) {
	t.Parallel()
	const source = "https://git.example.test:8443/team/app.git"
	readCount := 0
	read := func() (string, error) { readCount++; return "fixture-token", nil }
	for _, candidate := range [][3]string{
		{"http", "git.example.test:8443", "team/app.git"},
		{"https", "git.example.test", "team/app.git"},
		{"https", "git.example.test:8443", "team/other.git"},
		{"https", "git.example.test:8443", "team/app.git/other"},
		{"https", "git.example.test:8443", ""},
	} {
		reply, err := Credential(candidate[0], candidate[1], candidate[2], source, read)
		if err != nil || reply != "" {
			t.Fatal("credential lookup matched an unassigned Git URL")
		}
	}
	if readCount != 0 {
		t.Fatal("secret read for an unmatched URL")
	}
	reply, err := Credential("https", "git.example.test:8443", "team/app.git", source, read)
	if err != nil || readCount != 1 || reply != "username=x-access-token\npassword=fixture-token\n\n" {
		t.Fatal("exact Git URL did not yield credential")
	}
}

func commitWorktree(t *testing.T, directory string) string {
	t.Helper()
	gitCommand(t, directory, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "--allow-empty", "-m", "fixture")
	return gitCommand(t, directory, "rev-parse", "HEAD")
}

func gitCommand(t *testing.T, directory string, args ...string) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "git", args...)
	cmd.Dir = directory
	cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("fixture git %s: %v: %s", args[0], err, out)
	}
	return strings.TrimSpace(string(out))
}

func TestBootstrapDoesNotCapGitObjectTransfer(t *testing.T) {
	t.Parallel()
	source := t.TempDir()
	gitCommand(t, source, "init", "-b", "main")
	file, err := os.Create(filepath.Join(source, "large.dat"))
	if err != nil {
		t.Fatal(err)
	}
	_, err = io.CopyN(file, rand.Reader, 65<<20)
	closeErr := file.Close()
	if err != nil || closeErr != nil {
		t.Fatalf("large object fixture: %v, %v", err, closeErr)
	}
	gitCommand(t, source, "add", "large.dat")
	base := commitWorktree(t, source)
	root := t.TempDir()
	assigned := map[string]task.RepositoryCheckout{"app": {URL: source, BaseCommit: base, BaseRef: "main", Branch: "tasks/work/dev", Access: task.RepositoryRead}}
	if err := Bootstrap(t.Context(), root, "", assigned, false); err != nil {
		t.Fatal(err)
	}
	if got, err := CurrentCommit(t.Context(), root, "app", assigned); err != nil || got != base {
		t.Fatalf("inspect large repository=%q, %v", got, err)
	}
	info, err := os.Stat(filepath.Join(root, "repos", "app", "large.dat"))
	if err != nil || info.Size() != 65<<20 {
		t.Fatalf("large object checkout: %v, %v", info, err)
	}
}
