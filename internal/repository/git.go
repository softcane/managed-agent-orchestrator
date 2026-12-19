package repository

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

// Git runs Git with an isolated environment and command configuration.
type Git struct {
	Dir        string
	allowFile  bool
	authURL    string
	authHeader string
	caFile     string
}

// Run executes bounded Git operations without exposing subprocess diagnostics.
func (g Git) Run(ctx context.Context, limit int, arguments ...string) ([]byte, error) {
	output := boundedBuffer{limit: limit}
	err := g.run(ctx, &output, arguments...)
	if output.overflow {
		return nil, task.ErrCapacity
	}
	if err != nil {
		return nil, err
	}
	return output.buffer.Bytes(), nil
}

func (g Git) run(ctx context.Context, output io.Writer, arguments ...string) error {
	args := []string{
		"-c", "core.hooksPath=/dev/null", "-c", "core.fsmonitor=false",
		"-c", "protocol.allow=never", "-c", "protocol.https.allow=always",
		"-c", "http.followRedirects=false", "-c", "credential.helper=",
		"-c", "transfer.fsckObjects=true", "-c", "submodule.recurse=false",
		"-c", "gc.auto=0", "-c", "maintenance.auto=false",
	}
	if g.caFile != "" {
		args = append(args, "-c", "http.sslCAInfo="+g.caFile)
	}
	if g.allowFile {
		args = append(args, "-c", "protocol.file.allow=always")
	}
	cmd := exec.CommandContext(ctx, "git", append(args, arguments...)...)
	cmd.Dir = g.Dir
	cmd.WaitDelay = time.Second
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if errors.Is(err, syscall.ESRCH) {
			return os.ErrProcessDone
		}
		return err
	}
	cmd.Env = []string{
		"PATH=" + os.Getenv("PATH"), "HOME=/dev/null", "LC_ALL=C",
		"GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=/dev/null", "GIT_TERMINAL_PROMPT=0",
		"GIT_NO_REPLACE_OBJECTS=1", "GIT_OPTIONAL_LOCKS=0",
	}
	if g.authHeader != "" {
		cmd.Env = append(cmd.Env,
			"GIT_CONFIG_COUNT=1",
			"GIT_CONFIG_KEY_0=http."+g.authURL+".extraHeader",
			"GIT_CONFIG_VALUE_0="+g.authHeader,
		)
	}
	cmd.Stdout, cmd.Stderr = output, io.Discard
	err := cmd.Run()
	if err != nil && cmd.Process != nil {
		// If Git exited before the context expired, a child can still own an
		// output pipe until WaitDelay. Stop the remaining process group then.
		_ = cmd.Cancel()
	}
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return task.ErrUnavailable
	}
	return nil
}

// RemoteGit configures an isolated client for one validated Git source.
func RemoteGit(directory, source, token, caFile string) Git {
	g := Git{Dir: directory, allowFile: filepath.IsAbs(source), caFile: caFile}
	if token != "" {
		g.authURL = source
		g.authHeader = "Authorization: Basic " + base64.StdEncoding.EncodeToString([]byte("x-access-token:"+token))
	}
	return g
}

// ValidToken reports whether a Git token is safe to use in HTTP authentication.
func ValidToken(token string) bool {
	return len(token) > 0 && len(token) <= 4096 && !strings.ContainsAny(token, "\r\n\x00")
}

// Commit resolves a Git reference to its exact full object name.
func (g Git) Commit(ctx context.Context, ref string) (string, error) {
	out, err := g.Run(ctx, 256, "rev-parse", "--verify", "--end-of-options", ref+"^{commit}")
	if err != nil {
		return "", err
	}
	commit := strings.TrimSpace(string(out))
	if !task.IsGitCommit(commit) {
		return "", task.ErrConflict
	}
	return commit, nil
}

type boundedBuffer struct {
	buffer   bytes.Buffer
	limit    int
	overflow bool
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	if len(p) > b.limit-b.buffer.Len() {
		b.overflow = true
		return 0, task.ErrCapacity
	}
	return b.buffer.Write(p)
}
