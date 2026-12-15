package coordination

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"maps"
	"slices"
	"strings"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
)

func (t *Tools) review(ctx context.Context, r workflow.Record, memberID string, attempt int64, actionID, raw string) (durable.Review, error) {
	var input struct {
		ResultID   string `json:"result_id"`
		Approved   *bool  `json:"approved"`
		Findings   string `json:"findings"`
		TestReport string `json:"test_report"`
	}
	if err := decode(raw, &input); err != nil {
		return durable.Review{}, err
	}
	if input.Approved == nil || strings.TrimSpace(input.Findings) == "" || len(input.Findings) > 8192 || len(input.TestReport) > 8192 {
		return durable.Review{}, task.ErrInvalid
	}
	d, err := t.Records.Get(ctx, r.Namespace, r.ID)
	if err != nil {
		return durable.Review{}, err
	}
	encoded, err := json.Marshal(input)
	if err != nil {
		return durable.Review{}, task.ErrInvalid
	}
	sum := sha256.Sum256(encoded)
	digest := hex.EncodeToString(sum[:])
	for _, prior := range d.Reviews {
		if prior.ID == actionID {
			if prior.MemberID != memberID || prior.Attempt != attempt || prior.RequestDigest != digest {
				return durable.Review{}, task.ErrConflict
			}
			prior.RequestDigest = ""
			return prior, nil
		}
	}
	result, err := t.Graphs.Result(ctx, r.Namespace, r.ID, input.ResultID)
	if err != nil {
		return durable.Review{}, err
	}
	if result.MemberID == memberID || result.Outcome != "success" || len(result.Repositories) == 0 {
		return durable.Review{}, task.ErrConflict
	}
	execution, err := t.execution(ctx, r, memberID, attempt)
	if err != nil {
		return durable.Review{}, err
	}
	for _, alias := range slices.Sorted(maps.Keys(result.Repositories)) {
		candidate := result.Repositories[alias]
		if _, selected := execution.Workflow.Repositories[alias]; !selected {
			return durable.Review{}, task.ErrConflict
		}
		head, err := t.Workspace.CurrentCommit(ctx, execution, alias)
		if err != nil {
			return durable.Review{}, err
		}
		if head != candidate.Commit {
			return durable.Review{}, task.ErrConflict
		}
		if err := t.verifyCommit(ctx, r.Namespace, r.Repositories[alias], candidate); err != nil {
			return durable.Review{}, err
		}
	}
	saved, err := t.Records.SaveReview(ctx, r.Namespace, r.ID, memberID, attempt, durable.Review{
		ID: actionID, RequestDigest: digest, ResultID: result.ID, AuthorMemberID: result.MemberID,
		Approved: *input.Approved, Findings: []string{input.Findings}, TestReport: input.TestReport,
	})
	saved.RequestDigest = ""
	return saved, err
}
