package task

import (
	"context"
	"errors"
	"time"
)

// PauseStage is the durable deletion fence for a Git-backed suspension.
type PauseStage string

// ErrOrdinaryMemberStop routes an already requested normal stop around suspension.
var ErrOrdinaryMemberStop = errors.New("ordinary member stop is not a workspace suspension")

// Pause stages record native shutdown, Git verification, and the final compute disposition.
const (
	PauseStopping  PauseStage = "stopping_writer"
	PauseVerifying PauseStage = "verifying_workspace"
	PauseDeleting  PauseStage = "deleting_verified_workspace"
	PauseRetained  PauseStage = "retained_unpushed_workspace"
)

// Pause outcome reasons identify closed attempts eligible for continuation.
const (
	PauseWorkspaceRetainedReason = "pause_workspace_unpushed"
	PauseWorkspaceClosedReason   = "pause_workspace_closed"
)

// SuspendWorkspace stops only the verified native writer, then verifies Git
// while compute is still available. A confirmed mismatch preserves compute.
func (e *Engine) SuspendWorkspace(ctx context.Context, namespace, id string, authorize func(context.Context) (int64, error), verify func(context.Context) error) (err error) {
	ctx, cancel := context.WithTimeout(ctx, 55*time.Second)
	defer cancel()
	release, locked, err := e.store.TryLock(ctx, id)
	if err != nil {
		return err
	}
	if !locked {
		return ErrUnavailable
	}
	defer func() { err = errors.Join(err, release()) }()

	record, err := e.store.Get(ctx, namespace, id)
	if err != nil || record.State == Closed {
		return err
	}
	if record.ExecutionBackend != "temporal" || !IsSelfHosted(record.Workflow.Binding) || record.Workflow.InspectionRetention {
		return ErrConflict
	}
	hasWorkspace := record.ComputeAttempted || record.SandboxName != "" || record.SandboxUID != ""
	if record.PauseStage == "" {
		if record.StopRequested {
			return ErrConflict
		}
		if _, err := authorize(ctx); err != nil {
			return err
		}
		if hasWorkspace {
			if err := verify(ctx); err != nil {
				return err
			}
		}
		revision, err := authorize(ctx)
		if err != nil {
			return err
		}
		record.PauseRevision = revision
		record.PauseStage = PauseStopping
		record.StopRequested = true
		record.State = Stopping
		if err := e.save(ctx, &record); err != nil {
			return err
		}
	}

	if record.PauseStage == PauseStopping {
		if err := e.pauseWriter(ctx, &record); err != nil {
			return err
		}
	}
	if record.PauseStage == PauseVerifying {
		if hasWorkspace {
			err := verify(ctx)
			if errors.Is(err, ErrConflict) {
				record.PauseStage = PauseRetained
				record.State = Closed
				record.ResourcesRetained = true
				// Retained Anthropic compute still needs its original private
				// work-secret evidence for ownership-checked Kubernetes deletion.
				record.Reason = PauseWorkspaceRetainedReason
				return e.save(ctx, &record)
			}
			if err != nil {
				return err
			}
		}
		record.PauseStage = PauseDeleting
		if err := e.save(ctx, &record); err != nil {
			return err
		}
	}
	if record.PauseStage != PauseDeleting {
		return ErrConflict
	}
	return e.deleteResources(ctx, &record)
}

func (e *Engine) pauseWriter(ctx context.Context, record *Record) error {
	var status cleanupStatus
	if record.CreateAttempted || record.SessionID != "" || record.ClaimAttempted {
		if err := e.runtime.ValidateBinding(record.Workflow.Binding); err != nil {
			status.held = "runtime_account_changed"
		} else if err := e.stopProvider(ctx, record, &status); err != nil {
			return err
		}
	}
	if record.ClaimAttempted && (record.Claim.ID == "" || record.Claim.SessionID != record.SessionID) {
		status.note("cleanup_work_identity_unknown", ErrUnknown)
	}
	if status.held != "" {
		return errors.Join(ErrUnknown, e.hold(ctx, record, status.held))
	}
	if status.pending != "" {
		record.State = Stopping
		return errors.Join(ErrUnavailable, e.pending(ctx, record, status.pending))
	}
	record.PauseStage = PauseVerifying
	record.State = Stopping
	record.Reason = ""
	return e.save(ctx, record)
}

// AdvanceCleanup performs terminal teardown, including a suspension interrupted
// by cancellation or expiry. It cannot be used for a live pause request.
func (e *Engine) AdvanceCleanup(ctx context.Context, namespace, id string) (err error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	release, locked, err := e.store.TryLock(ctx, id)
	if err != nil {
		return err
	}
	if !locked {
		return ErrUnavailable
	}
	defer func() { err = errors.Join(err, release()) }()
	record, err := e.store.Get(ctx, namespace, id)
	if err != nil || record.State == Closed {
		return err
	}
	if record.ExecutionBackend != "temporal" || !record.StopRequested {
		return ErrConflict
	}
	return e.stop(ctx, &record)
}
