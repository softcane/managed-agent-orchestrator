package task

import (
	"context"
	"errors"
	"maps"
	"slices"
)

const maxPodRestarts = 3

// Save each failed Pod identity before deletion. Retrying an uncertain delete
// uses that same identity and cannot spend another restart or delete its successor.
func (e *Engine) recoverPod(ctx context.Context, record *Record, failed FailedPod, replacement *PodIdentity) error {
	restarter, ok := e.compute.(PodRestarter)
	if !ok || failed.WorkspaceUID == "" {
		record.RuntimeTerminal = true
		record.Reason = "sandbox_container_terminated"
		return e.save(ctx, record)
	}
	for _, prior := range record.PodRestarts {
		if prior.UID == failed.UID && prior != failed {
			return e.hold(ctx, record, "sandbox_restart_identity_unconfirmed")
		}
	}
	if !slices.Contains(record.PodRestarts, failed) {
		if len(record.PodRestarts) >= maxPodRestarts {
			return e.hold(ctx, record, "sandbox_restart_limit_reached")
		}
		record.PodRestarts = append(slices.Clone(record.PodRestarts), failed)
		record.State = Launching
		record.Reason = "sandbox_pod_restart_pending"
		return e.save(ctx, record)
	}
	if ready, err := e.recoverInterruptedTools(ctx, record, failed); err != nil || !ready {
		return err
	}
	if err := restarter.RestartPod(ctx, *record, failed); err != nil {
		if errors.Is(err, ErrConflict) || errors.Is(err, ErrInvalid) {
			return e.hold(ctx, record, "sandbox_restart_identity_unconfirmed")
		}
		return e.pending(ctx, record, "sandbox_pod_restart_pending")
	}
	if replacement != nil {
		pod := *replacement
		record.WorkspacePod = &pod
		record.State = Running
		return e.pending(ctx, record, "waiting_for_provider_connection")
	}
	record.State = Launching
	return e.pending(ctx, record, "sandbox_pod_restart_pending")
}

// Freeze the pre-replacement call set. Newly emitted calls belong to the new
// connector and must never be reported as failures of the old Pod.
func (e *Engine) recoverInterruptedTools(ctx context.Context, record *Record, failed FailedPod) (bool, error) {
	runtime, ok := e.runtime.(InterruptedToolRuntime)
	if !ok {
		return true, nil
	}
	calls, prepared := record.PodToolRecovery[failed.UID]
	if !prepared {
		snapshot, err := runtime.PreparePodRecovery(ctx, createRequest(*record), record.SessionID, record.Claim)
		calls = snapshot.Tools
		if err != nil {
			return false, e.podToolRecoveryError(ctx, record, err)
		}
		if len(calls) > 64 {
			return false, e.hold(ctx, record, "sandbox_tool_recovery_unverified")
		}
		record.PodToolRecovery = maps.Clone(record.PodToolRecovery)
		if record.PodToolRecovery == nil {
			record.PodToolRecovery = make(map[string][]InterruptedTool)
		}
		record.PodToolRecovery[failed.UID] = slices.Clone(calls)
		record.Claim.ExpectedLastHeartbeat = snapshot.LastHeartbeat
		return false, e.save(ctx, record)
	}
	for i, call := range calls {
		if call.Confirmed {
			continue
		}
		settled, err := runtime.InterruptedToolSettled(ctx, createRequest(*record), record.SessionID, record.Claim, call)
		if err != nil {
			return false, e.podToolRecoveryError(ctx, record, err)
		}
		if !settled && call.Attempted {
			return false, e.hold(ctx, record, "sandbox_tool_recovery_outcome_unknown")
		}
		record.PodToolRecovery = maps.Clone(record.PodToolRecovery)
		updated := slices.Clone(calls)
		record.PodToolRecovery[failed.UID] = updated
		updated[i].Confirmed = settled
		if settled {
			record.State = Launching
			record.Reason = "sandbox_tool_recovery_pending"
			return false, e.save(ctx, record)
		}
		updated[i].Attempted = true
		if err = e.save(ctx, record); err != nil {
			return false, err
		}
		// Every dispatched result has durable intent. Acceptance is confirmed by a
		// fresh history read, including when the response was lost.
		err = runtime.ReportInterruptedTool(ctx, createRequest(*record), record.SessionID, record.Claim, call)
		if errors.Is(err, ErrNotDispatched) {
			record.PodToolRecovery = maps.Clone(record.PodToolRecovery)
			current := slices.Clone(record.PodToolRecovery[failed.UID])
			current[i].Attempted = false
			record.PodToolRecovery[failed.UID] = current
			return false, e.podToolRecoveryError(ctx, record, err)
		}
		return false, e.pending(ctx, record, "sandbox_tool_recovery_pending")
	}
	return true, nil
}

func (e *Engine) podToolRecoveryError(ctx context.Context, record *Record, err error) error {
	if errors.Is(err, ErrInvalid) || errors.Is(err, ErrConflict) || errors.Is(err, ErrUnknown) {
		return e.hold(ctx, record, "sandbox_tool_recovery_unverified")
	}
	return e.pending(ctx, record, "sandbox_tool_recovery_pending")
}
