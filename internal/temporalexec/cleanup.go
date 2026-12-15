package temporalexec

import (
	"context"
	"errors"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/temporalstate"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
)

// Cleanup stops an owned attempt without deleting its evidence.
func (a *Activities) Cleanup(ctx context.Context, input MemberInput) error {
	ctx = temporalstate.WithTask(ctx, input.Task.Namespace, input.Task.TaskID)
	d, err := a.Commands.Get(ctx, input.Task.Namespace, input.Task.TaskID)
	if err != nil {
		return safeError(err)
	}
	if input.Purge {
		if !d.RetainsInspection() || (!d.CleanupRequested && !terminalWorkspacePurge(d)) {
			return safeError(task.ErrConflict)
		}
		if !d.InspectionRetention {
			g, err := a.Graph.Snapshot(ctx, input.Task.Namespace, input.Task.TaskID)
			if err != nil {
				return safeError(err)
			}
			for _, m := range g.Members {
				if m.ID == input.MemberID && m.ExecutionID == input.ExecutionID && m.State != task.Closed {
					return safeError(a.Graph.CleanupMember(ctx, g.Namespace, g.ID, m.ID, m.ExecutionID))
				}
			}
		}
		return safeError(a.Graph.PurgeRetainedMember(ctx, input.Task.Namespace, input.Task.TaskID, input.MemberID, input.ExecutionID))
	}
	g, err := a.Graph.Snapshot(ctx, input.Task.Namespace, input.Task.TaskID)
	if err != nil {
		return safeError(err)
	}
	suspend := !d.CleanupRequested && d.DesiredState != durable.Cancelled && d.DesiredState != durable.Expired && !g.StopRequested && !d.DeadlineReached(time.Now()) && !completionReady(g)
	if suspend && (d.DesiredState == durable.Paused || questionBlocks(d, input.MemberID)) {
		parked, err := a.Graph.SuspendUnstarted(ctx, g.Namespace, g.ID, input.MemberID, input.ExecutionID)
		if err != nil {
			return safeError(err)
		}
		if parked {
			return nil
		}
	}
	for _, m := range g.Members {
		if m.ID != input.MemberID {
			continue
		}
		if m.ExecutionID != input.ExecutionID {
			return safeError(task.ErrConflict)
		}
		if suspend && !m.StopRequested && !m.RecoveryRequested && d.DesiredState != durable.Paused && !questionBlocks(d, m.ID) {
			// A retry of a superseded pause must leave the live member alone.
			return nil
		}
		if suspend && len(m.Workflow.Repositories) > 0 && m.Materialized && task.IsSelfHosted(m.Workflow.Binding) &&
			!m.RecoveryRequested && !m.Workflow.InspectionRetention {
			err := a.suspendWorkspace(ctx, d, g, m)
			if errors.Is(err, task.ErrOrdinaryMemberStop) {
				return safeError(a.Graph.CleanupMember(ctx, g.Namespace, g.ID, m.ID, m.ExecutionID))
			}
			return safeError(err)
		}
	}
	if suspend && questionBlocks(d, input.MemberID) {
		if err := a.Graph.WaitMember(ctx, g.Namespace, g.ID, input.MemberID, input.ExecutionID); err != nil {
			return safeError(err)
		}
	}
	return safeError(a.Graph.CleanupMember(ctx, input.Task.Namespace, input.Task.TaskID, input.MemberID, input.ExecutionID))
}

type workspaceSuspender interface {
	SuspendWorkspace(context.Context, string, string, string, string, bool, func(context.Context) (int64, error), func(context.Context) error) error
}

var errSupersededSuspension = errors.New("workspace suspension superseded")

func (a *Activities) suspendWorkspace(ctx context.Context, d durable.Task, g workflow.Record, m workflow.Member) error {
	suspender, ok := a.Graph.(workspaceSuspender)
	if !ok || a.Preparation == nil {
		return task.ErrUnavailable
	}
	authorize := func(ctx context.Context) (int64, error) {
		current, err := a.Commands.Get(ctx, g.Namespace, g.ID)
		if err != nil {
			return 0, err
		}
		if current.CleanupRequested || current.DesiredState == durable.Cancelled || current.DesiredState == durable.Expired ||
			current.DeadlineReached(time.Now()) ||
			(current.DesiredState != durable.Paused && !questionBlocks(current, m.ID)) {
			return 0, errSupersededSuspension
		}
		return current.Revision, nil
	}
	verify := func(ctx context.Context) error {
		return a.Preparation.PrepareCleanup(ctx, g.Namespace, g.ID, m.ID, m.ExecutionID)
	}
	err := suspender.SuspendWorkspace(ctx, g.Namespace, g.ID, m.ID, m.ExecutionID, questionBlocks(d, m.ID), authorize, verify)
	if errors.Is(err, errSupersededSuspension) {
		return nil
	}
	return err
}

func terminalWorkspacePurge(d durable.Task) bool {
	return d.WorkspaceRetention && !d.InspectionRetention &&
		(d.DesiredState == durable.Cancelled || d.DesiredState == durable.Expired)
}
