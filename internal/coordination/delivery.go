package coordination

import (
	"context"
	"errors"
	"maps"
	"slices"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
)

// Repositories verifies reachable commits using the admitted remote and its
// namespace-scoped credential. It has no write operation.
type Repositories interface {
	VerifyCommit(context.Context, string, task.RepositorySnapshot, task.RepositoryCommit) error
}

// VerifyResult checks each reported alias and reads its commit back from Git.
// The coordinator can cite an accepted result for work outside its checkout.
func (t *Tools) VerifyResult(ctx context.Context, r workflow.Record, m workflow.Member, commits map[string]task.RepositoryCommit, references []string, finalSuccess bool) error {
	ctx, cancel := context.WithDeadline(ctx, r.Deadline)
	defer cancel()
	requireReview := finalSuccess && r.Workflow.Policy != nil && r.Workflow.Policy.RequireIndependentReview
	needSources := requireReview
	if m.Role == "coordinator" {
		for alias := range commits {
			if _, selected := m.Workflow.Repositories[alias]; !selected {
				needSources = true
				break
			}
		}
	}
	var sources []workflow.Result
	if needSources {
		// Approval also looks up saved results when no references were supplied.
		// Reject before validation errors can disclose a match or an omitted alias.
		if (len(references) > 0 || len(commits) > 0) && !m.AllowsRepositoryEvidence() {
			return errors.New("saved repository evidence is unavailable to this attempt")
		}
		seen := make(map[string]bool, len(references))
		for _, id := range references {
			if seen[id] {
				return errors.New("duplicate result reference")
			}
			seen[id] = true
			result, err := t.Graphs.Result(ctx, r.Namespace, r.ID, id)
			if err != nil {
				if errors.Is(err, task.ErrNotFound) {
					return errors.New("result reference does not belong to this task")
				}
				return err
			}
			sources = append(sources, result)
		}
	}
	for _, alias := range slices.Sorted(maps.Keys(commits)) {
		candidate := commits[alias]
		repository, found := r.Repositories[alias]
		if !found || !task.IsGitCommit(candidate.Commit) || candidate.Ref == "" {
			return errors.New("repository result requires an attached alias, branch or tag, and full commit ID")
		}
		_, selected := m.Workflow.Repositories[alias]
		if !selected && !slices.ContainsFunc(sources, func(source workflow.Result) bool {
			return source.Repositories[alias].Commit == candidate.Commit
		}) {
			return errors.New("repository result requires a selected checkout or a reference to the same saved commit")
		}
		if err := t.verifyCommit(ctx, r.Namespace, repository, candidate); err != nil {
			return err
		}
	}
	if !requireReview {
		return nil
	}
	for _, source := range sources {
		if source.Outcome == "success" {
			for alias := range source.Repositories {
				if _, reported := commits[alias]; !reported {
					return errors.New("final result omits a repository from its accepted change evidence")
				}
			}
		}
	}
	if len(commits) == 0 {
		return nil
	}
	d, err := t.Records.Get(ctx, r.Namespace, r.ID)
	if err != nil {
		return err
	}
	return t.verifyApproval(ctx, r, d.Reviews, commits)
}

func (t *Tools) verifyCommit(ctx context.Context, namespace string, repository task.RepositorySnapshot, candidate task.RepositoryCommit) error {
	if t.Repositories == nil {
		return task.ErrUnavailable
	}
	err := t.Repositories.VerifyCommit(ctx, namespace, repository, candidate)
	if errors.Is(err, task.ErrNotFound) || errors.Is(err, task.ErrConflict) || errors.Is(err, task.ErrInvalid) {
		return errors.New("commit is not reachable from the reported repository ref")
	}
	if errors.Is(err, task.ErrCapacity) {
		return errors.New("repository ref verification exceeds available capacity")
	}
	if err != nil {
		return task.ErrUnavailable
	}
	return nil
}

// verifyApproval uses the most recent review decision for each candidate.
// One approved candidate must match the complete delivered commit set.
func (t *Tools) verifyApproval(ctx context.Context, r workflow.Record, reviews []durable.Review, commits map[string]task.RepositoryCommit) error {
	seen := make(map[string]bool)
	for _, review := range slices.Backward(reviews) {
		if seen[review.ResultID] {
			continue
		}
		seen[review.ResultID] = true
		if !review.Approved {
			continue
		}
		candidate, err := t.Graphs.Result(ctx, r.Namespace, r.ID, review.ResultID)
		if err != nil {
			return err
		}
		if candidate.MemberID == review.MemberID || candidate.MemberID != review.AuthorMemberID {
			return task.ErrConflict
		}
		if matchesDelivery(candidate.Repositories, commits) {
			return nil
		}
	}
	return errors.New("final repository commits require independent approval of the exact changes")
}

func matchesDelivery(candidate, delivery map[string]task.RepositoryCommit) bool {
	if len(candidate) != len(delivery) {
		return false
	}
	for alias, repository := range candidate {
		if delivery[alias].Commit != repository.Commit {
			return false
		}
	}
	return true
}
