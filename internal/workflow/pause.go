package workflow

import (
	"context"
	"errors"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

// SuspendWorkspace serializes workspace verification and native shutdown
// against the same graph lock as assignment advancement and replacement.
func (e *Engine) SuspendWorkspace(ctx context.Context, namespace, id, memberID, expectedExecutionID string, waitingForAnswer bool, authorize func(context.Context) (int64, error), verify func(context.Context) error) error {
	return e.temporalMutation(ctx, namespace, id, func(ctx context.Context, r *Record) error {
		index, err := currentMember(*r, memberID, expectedExecutionID)
		if err != nil {
			return err
		}
		m := &r.Members[index]
		if r.StopRequested || e.taskTimedOut(*r) || m.RecoveryRequested || m.State == task.Closed {
			return nil
		}
		previous := assignmentStatus(*m)
		child, err := e.executions.Get(ctx, namespace, m.ExecutionID)
		if err != nil {
			return err
		}
		if child.ParentID != r.ID || child.WorkItemID != m.ID || child.Attempt != m.Attempt {
			return task.ErrConflict
		}
		// A normal stop can be saved on either side before its projection catches
		// up. Its compute may already be gone. Only a persisted pause stage
		// authorizes continuing suspension after the pause itself is superseded.
		if child.PauseStage == "" && (m.StopRequested || child.StopRequested || child.State == task.Closed) {
			return task.ErrOrdinaryMemberStop
		}

		if syncClaimEvidence(m, child) {
			if err := e.saveAssignment(ctx, r, index, &previous); err != nil {
				return err
			}
			m = &r.Members[index]
		}

		suspendErr := e.executor.SuspendWorkspace(ctx, namespace, m.ExecutionID, authorize, verify)
		child, err = e.executions.Get(ctx, namespace, m.ExecutionID)
		if err != nil || child.PauseStage == "" {
			return errors.Join(suspendErr, err)
		}
		m.Materialized = true
		m.UnstartedSuspended = false
		m.WaitingForAnswer = m.WaitingForAnswer || waitingForAnswer
		syncMember(m, child)
		retireClosedResultReplies(r, *m)
		return errors.Join(suspendErr, e.saveAssignment(ctx, r, index, &previous))
	})
}
