// Package coordination joins verified provider tool calls to durable domain services.
package coordination

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
	kjson "sigs.k8s.io/json"
)

// Workspace operates on verified Git checkouts inside the owned sandbox.
type Workspace interface {
	Prepared(context.Context, task.Record) (string, bool, error)
	Release(context.Context, task.Record) error
	Initialized(context.Context, task.Record) error
	CurrentCommit(context.Context, task.Record, string) (string, error)
}

type persistentWorkspace interface {
	StorageIdentity(context.Context, task.Record, string) (string, error)
}

// PrepareExecution records init container readiness before releasing the native
// connector gate. The gate and receipt are scoped to the owned Pod UID.
func (t *Tools) PrepareExecution(ctx context.Context, ns, id, memberID, executionID string) error {
	if t.Workspace == nil || t.Executions == nil {
		return task.ErrUnavailable
	}
	r, err := t.Graphs.Get(ctx, ns, id)
	if err != nil {
		return err
	}
	execution, err := t.Executions.Get(ctx, ns, executionID)
	if err != nil || execution.WorkItemID != memberID || execution.ParentID != id {
		return task.ErrConflict
	}

	if err := t.Records.AttemptAllowed(ctx, ns, id, memberID, execution.Attempt); err != nil {
		return err
	}
	var cancel context.CancelFunc
	ctx, cancel = context.WithDeadline(ctx, r.Deadline)
	defer cancel()

	podID, prepared, err := t.Workspace.Prepared(ctx, execution)
	if err != nil {
		return err
	}
	// The runtime must reconcile a changed Pod's lease before its gate opens.
	if execution.WorkspacePod != nil && execution.WorkspacePod.UID != podID {
		return task.ErrConflict
	}
	d, err := t.Records.Get(ctx, ns, id)
	if err != nil {
		return err
	}
	if prepared {
		for _, receipt := range d.Restorations {
			if receipt.MemberID == memberID && receipt.Attempt == execution.Attempt && receipt.WorkspaceID == podID {
				return nil
			}
		}
		return task.ErrConflict
	}
	storageID := ""
	if persistent, ok := t.Workspace.(persistentWorkspace); ok {
		storageID, err = persistent.StorageIdentity(ctx, execution, podID)
		if err != nil {
			return err
		}
	}
	for _, receipt := range d.Restorations {
		if receipt.MemberID != memberID || receipt.Attempt != execution.Attempt || storageID == "" {
			continue
		}
		if receipt.StorageID != storageID {
			return task.ErrConflict
		}
		if receipt.WorkspaceID != podID && !slices.ContainsFunc(execution.PodRestarts, func(prior task.FailedPod) bool {
			return prior.UID == receipt.WorkspaceID && prior.WorkspaceUID == storageID
		}) {
			return task.ErrConflict
		}
	}
	if err := t.Workspace.Initialized(ctx, execution); err != nil {
		return err
	}
	if _, err = t.Records.SaveRestoration(ctx, ns, id, memberID, execution.Attempt, podID, storageID); err != nil {
		return err
	}
	if err = t.Records.AttemptAllowed(ctx, ns, id, memberID, execution.Attempt); err != nil {
		return err
	}
	if persistent, ok := t.Workspace.(persistentWorkspace); ok && storageID != "" {
		current, err := persistent.StorageIdentity(ctx, execution, podID)
		if err != nil {
			return err
		}
		if current != storageID {
			return task.ErrConflict
		}
	}
	return t.Workspace.Release(ctx, execution)
}

// Tools handles only authenticated calls whose origin was checked by a provider adapter.
type Tools struct {
	Records      *durable.Service
	Graphs       workflow.Store
	Executions   task.Store
	Workspace    Workspace
	Repositories Repositories
}

// HandleTool never accepts task, sender or execution authority from model arguments.
func (t *Tools) HandleTool(ctx context.Context, ns, id, memberID string, attempt int64, actionID string, call task.ToolCall) (string, error) {
	if err := t.Records.AttemptAllowed(ctx, ns, id, memberID, attempt); err != nil {
		return "", err
	}
	r, err := t.Graphs.Get(ctx, ns, id)
	if err != nil {
		return "", err
	}

	var cancel context.CancelFunc
	ctx, cancel = context.WithDeadline(ctx, r.Deadline)
	defer cancel()

	var value any
	switch call.Name {
	case "workflow_plan":
		var input struct {
			Text        string   `json:"text"`
			WorkItemIDs []string `json:"work_item_ids"`
			Objections  []string `json:"objections"`
			Abandoned   []string `json:"abandoned"`
		}
		if err = decode(call.Arguments, &input); err != nil {
			return "", err
		}
		value, err = t.Records.SavePlan(ctx, ns, id, memberID, attempt, durable.Plan{ID: actionID, Text: input.Text, WorkItemIDs: input.WorkItemIDs, Objections: input.Objections, Abandoned: input.Abandoned})
	case "workflow_question":
		var input struct {
			Text        string   `json:"text"`
			WorkItemIDs []string `json:"work_item_ids"`
		}
		if err = decode(call.Arguments, &input); err != nil {
			return "", err
		}
		if len(input.WorkItemIDs) == 0 {
			input.WorkItemIDs = []string{memberID}
		}
		value, err = t.Records.Ask(ctx, ns, id, memberID, attempt, durable.Question{ID: actionID, Text: input.Text, WorkItemIDs: input.WorkItemIDs})
	case "workflow_review":
		value, err = t.review(ctx, r, memberID, attempt, actionID, call.Arguments)
	case "workflow_evidence":
		var input struct {
			Kind   string `json:"kind"`
			Offset int    `json:"offset"`
			Limit  int    `json:"limit"`
		}
		if err = decode(call.Arguments, &input); err != nil {
			return "", err
		}
		i := slices.IndexFunc(r.Members, func(m workflow.Member) bool { return m.ID == memberID })
		if i < 0 || r.Members[i].Attempt != attempt || !r.Members[i].AllowsEvidence(input.Kind) {
			return "", task.ErrConflict
		}
		participant := r.Members[i]
		if input.Limit == 0 {
			input.Limit = 20
		}
		if input.Offset < 0 || input.Limit < 1 || input.Limit > 100 {
			return "", task.ErrInvalid
		}
		d, readErr := t.Records.Get(ctx, ns, id)
		if readErr != nil {
			return "", readErr
		}
		switch input.Kind {
		case "plans":
			value, err = boundedEvidencePage(d.Plans, input.Offset, input.Limit)
		case "questions":
			value, err = boundedEvidencePage(d.Questions, input.Offset, input.Limit)
		case "reviews":
			reviews := slices.Clone(d.Reviews)
			for i := range reviews {
				reviews[i].RequestDigest = ""
			}
			value, err = boundedEvidencePage(reviews, input.Offset, input.Limit)
		case "results":
			value, err = boundedEvidencePage(participant.VisibleResults(r.Results), input.Offset, input.Limit)
		default:
			return "", task.ErrInvalid
		}
	default:
		return "", task.ErrInvalid
	}
	if err != nil {
		return "", err
	}
	raw, err := json.Marshal(value)
	if err != nil {
		return "", task.ErrUnavailable
	}
	return string(raw), nil
}

type page[T any] struct {
	Items      []T `json:"items"`
	NextOffset int `json:"next_offset"`
}

// Count the encoded items, commas and the actual cursor in the JSON envelope.
// Always return the first item, even if a single stored record exceeds the budget.
func boundedEvidencePage[T any](items []T, offset, limit int) (page[T], error) {
	const maxPageBytes = 256 << 10
	offset = min(offset, len(items))
	result := page[T]{Items: items[offset:offset], NextOffset: -1}
	size := 0
	for i, item := range items[offset:min(offset+limit, len(items))] {
		raw, err := json.Marshal(item)
		if err != nil {
			return page[T]{}, task.ErrUnavailable
		}
		end := offset + i + 1
		next := end
		if end == len(items) {
			next = -1
		}
		envelope, err := json.Marshal(page[T]{Items: []T{}, NextOffset: next})
		if err != nil {
			return page[T]{}, task.ErrUnavailable
		}
		size += len(raw)
		if i > 0 && size+i+len(envelope) > maxPageBytes {
			break
		}
		result = page[T]{Items: items[offset:end], NextOffset: next}
	}
	return result, nil
}

func (t *Tools) execution(ctx context.Context, r workflow.Record, memberID string, attempt int64) (task.Record, error) {
	if t.Executions == nil || t.Workspace == nil {
		return task.Record{}, task.ErrUnavailable
	}
	for _, m := range r.Members {
		if m.ID == memberID && m.Attempt == attempt {
			execution, err := t.Executions.Get(ctx, r.Namespace, m.ExecutionID)
			if err != nil {
				return task.Record{}, err
			}
			if execution.ID != m.ExecutionID || execution.Namespace != r.Namespace || execution.ParentID != r.ID || execution.WorkItemID != memberID || execution.Attempt != attempt {
				return task.Record{}, task.ErrConflict
			}
			return execution, nil
		}
	}
	return task.Record{}, task.ErrConflict
}

// Validate applies permission and completion guards before a graph effect.
func (t *Tools) Validate(ctx context.Context, r workflow.Record, m workflow.Member, call task.ToolCall) error {
	if err := t.Records.AttemptAllowed(ctx, r.Namespace, r.ID, m.ID, m.Attempt); err != nil {
		return err
	}
	d, err := t.Records.Get(ctx, r.Namespace, r.ID)
	if err != nil {
		return err
	}
	policy := r.Workflow.Policy
	if call.Name == "workflow_delegate" || call.Name == "workflow_plan" {
		for _, q := range d.Questions {
			if q.CommandID == "" && slices.Contains(q.WorkItemIDs, m.ID) {
				return task.ErrConflict
			}
		}
	}
	if call.Name == "workflow_delegate" && policy != nil && policy.RequireSavedPlan && len(d.Plans) == 0 {
		return task.ErrConflict
	}
	if call.Name == "workflow_result" {
		var result struct {
			Outcome      string `json:"outcome"`
			CompleteTask *bool  `json:"complete_task"`
		}
		if err := json.Unmarshal([]byte(call.Arguments), &result); err != nil {
			return task.ErrInvalid
		}
		final := m.Role == "coordinator" && (result.CompleteTask != nil && *result.CompleteTask)
		if result.Outcome == "success" && (final || m.Role != "coordinator") {
			for _, q := range d.Questions {
				if q.CommandID == "" && (final || slices.Contains(q.WorkItemIDs, m.ID)) {
					return task.ErrConflict
				}
			}
			if final && policy != nil && policy.RequireSavedPlan && len(d.Plans) == 0 {
				return task.ErrConflict
			}
		}
	}
	return nil
}

func decode(raw string, dst any) error {
	issues, err := kjson.UnmarshalStrict([]byte(raw), dst)
	if err != nil || len(issues) != 0 {
		return task.ErrInvalid
	}
	return nil
}

// PrepareCleanup verifies that a fresh sandbox could recover every checkout
// before allowing a pause to delete the current one.
func (t *Tools) PrepareCleanup(ctx context.Context, ns, id, memberID, executionID string) error {
	r, err := t.Graphs.Get(ctx, ns, id)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithDeadline(ctx, r.Deadline)
	defer cancel()
	for _, m := range r.Members {
		if m.ID != memberID || m.ExecutionID != executionID {
			continue
		}
		if len(m.Workflow.Repositories) == 0 {
			return nil
		}
		execution, err := t.execution(ctx, r, memberID, m.Attempt)
		if err != nil {
			return err
		}
		for _, alias := range slices.Sorted(maps.Keys(execution.Workflow.Repositories)) {
			checkout := execution.Workflow.Repositories[alias]
			head, err := t.Workspace.CurrentCommit(ctx, execution, alias)
			if err != nil {
				return err
			}
			if head == checkout.BaseCommit {
				continue
			}
			branchRef := ""
			if checkout.Access == task.RepositoryWrite {
				branchRef = "refs/heads/" + checkout.Branch
			}
			if err := t.verifyRecoverable(ctx, r, alias, branchRef, head); err != nil {
				return err
			}
		}
		return nil
	}
	return task.ErrConflict
}

func (t *Tools) verifyRecoverable(ctx context.Context, r workflow.Record, alias, branch, head string) error {
	if t.Repositories == nil {
		return task.ErrUnavailable
	}
	repository := r.Repositories[alias]
	if branch != "" {
		err := t.Repositories.VerifyCommit(ctx, r.Namespace, repository, task.RepositoryCommit{Ref: branch, Commit: head})
		if err == nil || !unreachable(err) {
			return err
		}
	}
	for _, ref := range slices.Backward(r.Results) {
		result, err := t.Graphs.Result(ctx, r.Namespace, r.ID, ref.ID)
		if err != nil {
			return err
		}
		candidate := result.Repositories[alias]
		if candidate.Commit != head || candidate.Ref == branch {
			continue
		}
		err = t.Repositories.VerifyCommit(ctx, r.Namespace, repository, candidate)
		if err == nil || !unreachable(err) {
			return err
		}
	}
	return task.ErrConflict
}

func unreachable(err error) bool {
	return errors.Is(err, task.ErrNotFound) || errors.Is(err, task.ErrConflict)
}
