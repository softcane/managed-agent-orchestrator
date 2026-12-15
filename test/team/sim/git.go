package sim

import (
	"net/http"
	"net/http/cgi"
	"net/http/httptest"
	"os/exec"
	"path/filepath"
	"strings"
)

// GitRemote serves fixture bare repositories using Git's smart HTTP protocol.
type GitRemote struct {
	Directory string
	Backend   string
}

// GitBackend returns the path to the Git HTTP server bundled with Git.
func GitBackend() (string, error) {
	out, err := exec.Command("git", "--exec-path").Output()
	if err != nil {
		return "", err
	}
	return filepath.Join(strings.TrimSpace(string(out)), "git-http-backend"), nil
}

func (g GitRemote) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	repo, endpoint, ok := strings.Cut(strings.TrimPrefix(r.URL.Path, "/git/"), "/")
	if !ok || (repo != "calculator.git" && repo != "formatter.git") {
		http.NotFound(w, r)
		return
	}
	var push bool
	switch {
	case r.Method == http.MethodGet && endpoint == "info/refs":
		switch r.URL.Query().Get("service") {
		case "git-upload-pack":
		case "git-receive-pack":
			push = true
		default:
			http.NotFound(w, r)
			return
		}
	case r.Method == http.MethodPost && endpoint == "git-upload-pack":
	case r.Method == http.MethodPost && endpoint == "git-receive-pack":
		push = true
	default:
		http.NotFound(w, r)
		return
	}
	username, token, _ := r.BasicAuth()
	name := strings.TrimSuffix(repo, ".git")
	canWrite := token == "fixture-git-"+name+"-write"
	canRead := token == "fixture-git-"+name+"-read"
	if username != "x-access-token" || (!canWrite && !canRead) {
		w.Header().Set("WWW-Authenticate", `Basic realm="Git fixture"`)
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	if push && !canWrite {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	backend := &cgi.Handler{
		Path: g.Backend,
		Root: "/git",
		Env: []string{
			"GIT_PROJECT_ROOT=" + g.Directory,
			"GIT_HTTP_EXPORT_ALL=1",
			"REMOTE_USER=fixture",
			"GIT_CONFIG_COUNT=1",
			"GIT_CONFIG_KEY_0=http.receivepack",
			"GIT_CONFIG_VALUE_0=true",
		},
	}
	if endpoint == "git-receive-pack" && r.Header.Get("X-Fixture-Lose-Push-Reply") == "true" {
		// Let Git finish the mutation, then drop the normal acknowledgment.
		backend.ServeHTTP(httptest.NewRecorder(), r)
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	backend.ServeHTTP(w, r)
}
