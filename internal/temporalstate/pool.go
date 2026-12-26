package temporalstate

import (
	"context"
	"math"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// PoolActivity runs on the control worker, outside deterministic workflow code.
const PoolActivity = "orchestrator.reserve-environment.v1"
const poolUpdate = "reserve-environment.v1"

// PoolRequest addresses one persisted candidate. A higher sequence is issued
// only after a definitive conflict on the previous queue.
type PoolRequest struct {
	QueueID  string
	Owner    string
	Sequence int64
}

// A busy decision must survive both a lost response and Continue-As-New.
// Otherwise a delayed request could acquire this queue after the execution
// has moved to another one. Store only the highest rejected probe per owner.
func (s *QueueState) tryPool(req PoolRequest) bool {
	s.Changes++
	if req.Owner == "" || req.Sequence <= 0 || s.Retired[req.Owner] || s.Rejected[req.Owner] >= req.Sequence {
		return false
	}
	if s.Owner != "" && s.Owner != req.Owner {
		if s.Rejected == nil {
			s.Rejected = make(map[string]int64)
		}
		s.Rejected[req.Owner] = req.Sequence
		return false
	}
	s.Owner = req.Owner
	return true
}

// TryPoolQueue is idempotent for a specific owner and sequence. A transport
// failure is never interpreted as a busy answer.
func (s *Client) TryPoolQueue(ctx context.Context, req PoolRequest) (bool, error) {
	if err := s.startQueue(ctx, req.QueueID); err != nil {
		return false, err
	}
	h, err := s.client.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{WorkflowID: req.QueueID, UpdateName: poolUpdate, WaitForStage: client.WorkflowUpdateStageCompleted, Args: []any{req}})
	if err != nil {
		return false, classify(err)
	}
	var granted bool
	if err = h.Get(ctx, &granted); err != nil {
		return false, classify(err)
	}
	return granted, nil
}

// SelectEnvironment asks the task workflow to make one bounded selection step.
func (s *Client) SelectEnvironment(ctx context.Context, r task.Record) error {
	_, err := s.update(ctx, r.Namespace, r.ParentID, Request{Kind: poolUpdate, ID: r.ID, Revision: r.Revision})
	return err
}

func (s *State) poolRequest(req Request, now time.Time) (PoolRequest, bool) {
	r, ok := s.Executions[req.ID]
	b := r.Workflow.Binding
	if !ok || r.Revision != req.Revision || !s.fenced(r.ID, req.Owner, now) || !s.allowed(r, now) ||
		r.State != task.Accepted || r.StopRequested || r.CreateAttempted || r.ClaimAttempted || r.ComputeAttempted ||
		r.SessionID != "" || r.RuntimeEnvironmentID != "" || b.Provider != "anthropic" || !task.IsSelfHosted(b) ||
		r.PoolProbe < 0 || r.PoolProbe == math.MaxInt64 || b.Pool == nil || len(b.Pool.Entries) < 2 ||
		b.Pool.Entries[r.PoolProbe%int64(len(b.Pool.Entries))] != b.PoolEntry() {
		return PoolRequest{}, false
	}
	return PoolRequest{QueueID: queueID(r), Owner: r.Namespace + "/" + r.ID, Sequence: r.PoolProbe + 1}, true
}

func (s *State) selectEnvironment(ctx workflow.Context, req Request) (Response, error) {
	candidate, ok := s.poolRequest(req, workflow.Now(ctx))
	if !ok {
		return Response{}, temporal.NewNonRetryableApplicationError(task.ErrConflict.Error(), task.ErrConflict.Error(), nil)
	}
	local := workflow.WithLocalActivityOptions(ctx, workflow.LocalActivityOptions{StartToCloseTimeout: 10 * time.Second, RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 1}})
	var granted bool
	if err := workflow.ExecuteLocalActivity(local, PoolActivity, candidate).Get(local, &granted); err != nil {
		return Response{}, temporal.NewNonRetryableApplicationError(task.ErrUnavailable.Error(), task.ErrUnavailable.Error(), nil)
	}
	if err := s.commitPool(req, candidate, granted, workflow.Now(ctx)); err != nil {
		return Response{}, temporal.NewNonRetryableApplicationError(task.ErrConflict.Error(), task.ErrConflict.Error(), nil)
	}
	return Response{Found: true}, nil
}

// Recheck the attempt and lock after yielding. On cancellation the saved
// candidate still identifies the only possibly outstanding reservation.
func (s *State) commitPool(req Request, candidate PoolRequest, granted bool, now time.Time) error {
	current, ok := s.poolRequest(req, now)
	if !ok || candidate != current {
		return task.ErrConflict
	}
	r := s.Executions[req.ID]
	b := r.Workflow.Binding
	if granted {
		r.RuntimeEnvironmentID = b.EnvironmentID
		r.Reason = ""
	} else {
		r.PoolProbe++
		r.Workflow.Binding = b.WithEnvironment(b.Pool.Entries[r.PoolProbe%int64(len(b.Pool.Entries))])
		r.Reason = "waiting_for_environment"
	}
	r.Revision++
	r.UpdatedAt = now
	s.Executions[r.ID] = r
	return nil
}
