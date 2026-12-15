// Package workspaceio bootstraps sandbox Git checkouts and reports workspace metadata.
package workspaceio

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/softcane/managed-agent-orchestrator/internal/repository"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

const (
	// MaxBytes bounds messages for the helper's metadata-only protocol.
	MaxBytes = 16 << 10
	// RepositoriesEnv names the sandbox's assigned repository metadata.
	RepositoriesEnv = "MAO_GIT_REPOSITORIES"
	// CredentialsDirectory is the read-only projection of selected Git secret keys.
	CredentialsDirectory = "/var/run/mao/git"
)

// Request selects a workspace metadata operation.
type Request struct {
	Operation     string `json:"operation"`
	LastHeartbeat string `json:"last_heartbeat,omitempty"`
	Alias         string `json:"alias,omitempty"`
}

// Response reports workspace metadata for one Pod.
type Response struct {
	Commit   string `json:"commit,omitempty"`
	PodUID   string `json:"pod_uid"`
	Prepared bool   `json:"prepared,omitempty"`
	Failure  string `json:"failure,omitempty"`
}

// Bootstrap creates regular Git clones and preserves any existing worktrees.
func Bootstrap(ctx context.Context, directory, credentialsDirectory string, checkouts map[string]task.RepositoryCheckout, recoverRemoteBranch bool) error {
	if len(checkouts) == 0 {
		return nil
	}
	if err := os.MkdirAll(directory, 0755); err != nil {
		return task.ErrUnavailable
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return task.ErrUnavailable
	}
	defer root.Close() //nolint:errcheck // Directory descriptor cleanup.
	if err := root.Mkdir("repos", 0755); err != nil && !errors.Is(err, os.ErrExist) {
		return task.ErrUnavailable
	}
	repos := filepath.Join(directory, "repos")
	if !isDirectory(repos) {
		return task.ErrConflict
	}
	for alias, checkout := range checkouts {
		if !repository.ValidAlias(alias) || !task.IsGitCommit(checkout.BaseCommit) ||
			!repository.ValidBranch(checkout.Branch) ||
			(!repository.ValidHTTPSURL(checkout.URL) && (!filepath.IsAbs(checkout.URL) || checkout.CredentialRef != nil)) {
			return task.ErrInvalid
		}
		if err := bootstrapRepository(ctx, repos, credentialsDirectory, alias, checkout, recoverRemoteBranch); err != nil {
			return err
		}
	}
	return nil
}

func bootstrapRepository(ctx context.Context, repos, credentialsDirectory, alias string, checkout task.RepositoryCheckout, recoverRemoteBranch bool) error {
	target := filepath.Join(repos, alias)
	if _, err := os.Lstat(target); !errors.Is(err, os.ErrNotExist) {
		if err != nil || !isDirectory(target) || !isDirectory(filepath.Join(target, ".git")) {
			return task.ErrConflict
		}
		// Existing worktrees belong to the agent, including edits and Git config.
		return nil
	}
	var token string
	if checkout.CredentialRef != nil {
		value, err := ReadCredential(credentialsDirectory, alias)
		if err != nil {
			return err
		}
		token = value
	}
	// Clone into a sibling, then rename it only when its worktree is usable.
	stage, err := os.MkdirTemp(repos, ".mao-clone-")
	if err != nil {
		return task.ErrUnavailable
	}
	defer os.RemoveAll(stage) //nolint:errcheck // Best effort cleanup of an interrupted clone.
	git := repository.RemoteGit(stage, checkout.URL, token, os.Getenv("GIT_SSL_CAINFO"))
	if _, err := git.Run(ctx, 4096, "clone", "--no-checkout", "--no-local", "--", checkout.URL, "."); err != nil {
		return err
	}
	start := checkout.BaseCommit
	if recoverRemoteBranch && checkout.Access == "write" {
		if remote, err := git.Commit(ctx, "refs/remotes/origin/"+checkout.Branch); err == nil {
			start = remote
		}
	}
	if _, err := git.Commit(ctx, start); err != nil {
		if !repository.ValidBranch(checkout.BaseRef) {
			return task.ErrConflict
		}
		if _, err := git.Run(ctx, 4096, "fetch", "--no-tags", "--", "origin", checkout.BaseRef); err != nil {
			return err
		}
		if _, err := git.Commit(ctx, start); err != nil {
			return task.ErrConflict
		}
	}
	if _, err := git.Run(ctx, 4096, "switch", "-c", checkout.Branch, start); err != nil {
		return err
	}
	config := [][2]string{
		{"user.name", "Orchestrator Agent"},
		{"user.email", "agent@orchestrator.invalid"},
		{"http.followRedirects", "false"},
		// Agent shells can have a TTY but no user to dismiss an interactive pager.
		{"core.pager", "cat"},
	}
	if checkout.CredentialRef != nil {
		config = append(config, [2]string{"credential.useHttpPath", "true"}, [2]string{"credential.helper", ""},
			[2]string{"credential.helper", "!/usr/local/bin/mao-workspace credential " + alias + " '" + strings.ReplaceAll(checkout.URL, "'", "'\\''") + "'"})
	}
	if checkout.Access == "write" {
		config = append(config, [2]string{"branch." + checkout.Branch + ".remote", "origin"}, [2]string{"branch." + checkout.Branch + ".merge", "refs/heads/" + checkout.Branch})
	}
	for _, entry := range config {
		if _, err := git.Run(ctx, 1024, "config", "--local", "--add", entry[0], entry[1]); err != nil {
			return err
		}
	}
	if err := os.Rename(stage, target); err != nil {
		return task.ErrConflict
	}
	return nil
}

// CurrentCommit returns the exact clean worktree HEAD for an assigned alias.
func CurrentCommit(ctx context.Context, directory, alias string, checkouts map[string]task.RepositoryCheckout) (string, error) {
	if _, ok := checkouts[alias]; !ok || !repository.ValidAlias(alias) {
		return "", task.ErrInvalid
	}
	repos := filepath.Join(directory, "repos")
	checkout := filepath.Join(repos, alias)
	if !isDirectory(repos) || !isDirectory(checkout) || !isDirectory(filepath.Join(checkout, ".git")) {
		return "", task.ErrConflict
	}
	git := repository.Git{Dir: checkout}
	head, err := git.Commit(ctx, "HEAD")
	if err != nil {
		return "", err
	}
	out, err := git.Run(ctx, 1, "status", "--porcelain=v1", "--untracked-files=normal", "--ignore-submodules=none")
	if errors.Is(err, task.ErrCapacity) || len(out) != 0 {
		return "", task.ErrConflict
	}
	if err != nil {
		return "", err
	}
	return head, nil
}

func isDirectory(name string) bool {
	info, err := os.Lstat(name)
	return err == nil && info.IsDir()
}

// ReadCredential reads the token selected for an alias.
func ReadCredential(directory, alias string) (string, error) {
	if !repository.ValidAlias(alias) {
		return "", task.ErrInvalid
	}
	value, err := os.ReadFile(filepath.Join(directory, alias))
	if err != nil || !repository.ValidToken(string(value)) {
		return "", task.ErrUnavailable
	}
	return string(value), nil
}

// Credential replies to a normal Git credential lookup for an exact URL.
func Credential(protocol, host, path, source string, read func() (string, error)) (string, error) {
	if !repository.ValidHTTPSURL(source) || protocol != "https" || strings.ContainsAny(host+path, "\r\n\x00") ||
		protocol+"://"+host+"/"+path != source {
		return "", nil
	}
	token, err := read()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("username=x-access-token\npassword=%s\n\n", token), nil
}
