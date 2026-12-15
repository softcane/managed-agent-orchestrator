// Package repository resolves and verifies Git inputs through read-only remotes.
package repository

import (
	"context"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

var (
	refPattern   = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._/-]{0,255}$`)
	remotePath   = regexp.MustCompile(`^/[a-zA-Z0-9_.-]+/[a-zA-Z0-9_.-]+$`)
	aliasPattern = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$`)
)

// ValidAlias reports whether an alias is a DNS label safe as one path element.
func ValidAlias(value string) bool { return aliasPattern.MatchString(value) }

func validRef(value string) bool {
	if !refPattern.MatchString(value) || strings.Contains(value, "..") || strings.HasSuffix(value, ".") {
		return false
	}
	for part := range strings.SplitSeq(value, "/") {
		if part == "" || strings.HasPrefix(part, ".") || strings.HasSuffix(part, ".lock") {
			return false
		}
	}
	return true
}

// ValidBranch reports whether a value is a safe branch name for a checkout.
func ValidBranch(value string) bool { return validRef(value) }

// ValidHTTPSURL reports whether a source is a canonical, credential-free HTTPS Git URL.
func ValidHTTPSURL(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil ||
		u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.RawPath != "" ||
		!remotePath.MatchString(u.Path) || raw != u.String() {
		return false
	}
	for part := range strings.SplitSeq(strings.TrimPrefix(u.Path, "/"), "/") {
		if part == "." || part == ".." {
			return false
		}
	}
	return true
}

// Resolver permits HTTPS repositories on administrator-approved hosts.
// LocalRoot optionally permits repositories below one dedicated fixture root.
type Resolver struct {
	AllowedHosts []string
	LocalRoot    string
	CAFile       string
	Credential   func(context.Context, string, task.SecretReference) (string, error)
}

func (r *Resolver) source(raw string) (string, error) {
	if filepath.IsAbs(raw) && r.LocalRoot != "" {
		root, err := filepath.EvalSymlinks(r.LocalRoot)
		if err != nil {
			return "", task.ErrInvalid
		}
		source, err := filepath.EvalSymlinks(raw)
		if err != nil {
			return "", task.ErrInvalid
		}
		rel, err := filepath.Rel(root, source)
		if err != nil || rel == "." || !filepath.IsLocal(rel) {
			return "", task.ErrInvalid
		}
		return source, nil
	}
	if !ValidHTTPSURL(raw) {
		return "", task.ErrInvalid
	}
	u, _ := url.Parse(raw)
	for _, host := range r.AllowedHosts {
		if u.Host == host {
			return raw, nil
		}
	}
	return "", task.ErrInvalid
}

// Resolve identifies the exact commit selected at admission.
func (r *Resolver) Resolve(ctx context.Context, namespace string, input task.RepositoryInput) (task.RepositorySnapshot, error) {
	if !validRef(input.Ref) {
		return task.RepositorySnapshot{}, task.ErrInvalid
	}
	snapshot := task.RepositorySnapshot{URL: input.URL, RequestedRef: input.Ref, Access: input.Access, CredentialRef: input.CredentialRef}
	err := r.withRemote(ctx, namespace, snapshot, func(git Git, source string) error {
		if err := fetch(ctx, git, source, input.Ref, true); err != nil {
			return err
		}
		commit, err := git.Commit(ctx, "FETCH_HEAD")
		if err != nil {
			return err
		}
		snapshot.Revision = commit
		return nil
	})
	if err != nil {
		return task.RepositorySnapshot{}, err
	}
	return snapshot, nil
}

// VerifyCommit proves that the exact commit is reachable through the named remote ref.
func (r *Resolver) VerifyCommit(ctx context.Context, namespace string, snapshot task.RepositorySnapshot, submitted task.RepositoryCommit) error {
	branch := strings.HasPrefix(submitted.Ref, "refs/heads/")
	tag := strings.HasPrefix(submitted.Ref, "refs/tags/")
	if !task.IsGitCommit(submitted.Commit) || !validRef(submitted.Ref) || (!branch && !tag) {
		return task.ErrInvalid
	}
	return r.withRemote(ctx, namespace, snapshot, func(git Git, source string) error {
		tip, err := advertisedRef(ctx, git, source, submitted.Ref)
		if err != nil {
			return err
		}
		// Git branch refs can only be updated to commit objects. Tags can
		// point to trees or blobs, so verify their peeled type with Git.
		if branch && tip == submitted.Commit {
			return nil
		}

		if err := fetch(ctx, git, source, submitted.Ref, false); err != nil {
			return err
		}
		commit, err := git.Commit(ctx, submitted.Commit)
		if err != nil || commit != submitted.Commit {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return task.ErrConflict
		}
		if _, err := git.Run(ctx, 1024, "merge-base", "--is-ancestor", submitted.Commit, "FETCH_HEAD^{commit}"); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return task.ErrConflict
		}
		return nil
	})
}

func advertisedRef(ctx context.Context, git Git, source, ref string) (string, error) {
	out, err := git.Run(ctx, 2048, "ls-remote", "--", source, ref)
	if err != nil {
		return "", err
	}
	for line := range strings.SplitSeq(strings.TrimSpace(string(out)), "\n") {
		object, name, ok := strings.Cut(line, "\t")
		if ok && name == ref && task.IsGitCommit(object) {
			return object, nil
		}
	}
	return "", task.ErrNotFound
}

func (r *Resolver) withRemote(ctx context.Context, namespace string, snapshot task.RepositorySnapshot, work func(Git, string) error) error {
	source, err := r.source(snapshot.URL)
	if err != nil {
		return err
	}
	var token string
	if snapshot.CredentialRef != nil {
		if filepath.IsAbs(source) {
			return task.ErrInvalid
		}
		if r.Credential == nil {
			return task.ErrUnavailable
		}
		token, err = r.Credential(ctx, namespace, *snapshot.CredentialRef)
		if err != nil || !ValidToken(token) {
			return task.ErrUnavailable
		}
	}
	directory, err := os.MkdirTemp("", "mao-git-")
	if err != nil {
		return task.ErrUnavailable
	}
	defer os.RemoveAll(directory) //nolint:errcheck // Best effort cleanup of ephemeral Git objects.
	git := RemoteGit(directory, source, token, r.CAFile)
	args := []string{"init", "--bare", "--template="}
	objectID := snapshot.Revision
	if objectID == "" {
		if task.IsGitCommit(snapshot.RequestedRef) {
			objectID = snapshot.RequestedRef
		} else {
			refs, err := git.Run(ctx, 4096, "ls-remote", "--", source, snapshot.RequestedRef, "HEAD")
			if err != nil {
				return err
			}
			objectID, _, _ = strings.Cut(string(refs), "\t")
		}
	}
	if len(objectID) == 64 {
		args = append(args, "--object-format=sha256")
	}
	if _, err := git.Run(ctx, 1024, args...); err != nil {
		return err
	}
	return work(git, source)
}

func fetch(ctx context.Context, git Git, source, ref string, shallow bool) error {
	args := []string{"fetch", "--filter=blob:none", "--no-tags", "--no-recurse-submodules"}
	if shallow {
		args = append(args, "--depth=1")
	}
	_, err := git.Run(ctx, 1024, append(args, "--", source, ref)...)
	return err
}
