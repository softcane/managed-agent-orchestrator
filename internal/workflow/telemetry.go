package workflow

import (
	"context"
	"log/slog"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/telemetry"
)

type assignmentObservation struct {
	state             string
	reason            string
	sessionPresent    bool
	materialized      bool
	resourcesRetained bool
	createFailure     task.SessionCreateFailure
}

// saveAssignment reports changes only after the revision-fenced graph update
// succeeds. Observations that leave the persisted projection unchanged are quiet.
func (e *Engine) saveAssignment(ctx context.Context, r *Record, index int, previous *assignmentObservation) error {
	if err := e.save(ctx, r); err != nil || e.Logger == nil {
		return err
	}
	m := r.Members[index]
	current := assignmentStatus(m)
	if current == *previous {
		return nil
	}
	fields := []slog.Attr{
		assignmentProvider(m.Workflow.Binding.Provider), slog.String("previous_state", previous.state),
		slog.String("state", current.state), slog.String("reason", current.reason),
		slog.Bool("session_present", current.sessionPresent), slog.Bool("materialized", current.materialized),
		slog.Bool("resources_retained", current.resourcesRetained),
	}
	if current.createFailure.Valid() {
		fields = append(fields, slog.String("create_stage", current.createFailure.Stage),
			slog.Int("create_http_status", current.createFailure.HTTPStatus),
			slog.String("create_category", current.createFailure.Category),
			slog.Bool("create_definitely_not_created", current.createFailure.DefinitelyNotCreated))
	}
	e.logAssignment(ctx, *r, m.ID, m.ExecutionID, "assignment_transition", fields...)
	*previous = current
	return nil
}

func (e *Engine) logAssignment(ctx context.Context, r Record, memberID, executionID, event string, fields ...slog.Attr) {
	if e.Logger == nil {
		return
	}
	attrs := telemetry.TaskAttrs(r.Namespace, r.ID)
	attrs = append(attrs, telemetry.AssignmentAttrs(memberID, executionID)...)
	attrs = append(attrs, telemetry.ActivityRunAttrs(ctx)...)
	e.Logger.LogAttrs(ctx, slog.LevelInfo, event, append(attrs, fields...)...)
}

func assignmentProvider(provider string) slog.Attr {
	switch provider {
	case "openai", "anthropic":
	default:
		provider = "other"
	}
	return slog.String("provider", provider)
}

func assignmentStatus(m Member) assignmentObservation {
	state := "unknown"
	switch m.State {
	case task.Accepted, task.Creating, task.Claiming, task.Launching, task.Running,
		task.Completed, task.Stopping, task.Closed, task.Held:
		state = string(m.State)
	}
	observation := assignmentObservation{
		state: state, reason: assignmentReason(m.Reason), sessionPresent: m.SessionID != "",
		materialized: m.Materialized, resourcesRetained: m.ResourcesRetained,
	}
	if m.CreateFailure != nil && m.CreateFailure.Valid() {
		observation.createFailure = *m.CreateFailure
	}
	return observation
}

func assignmentReason(reason string) string {
	switch reason {
	case "",
		"deadline_reached", "execution_record_missing", "invalid_saved_state", "runtime_account_changed",
		"session_observation_unavailable", "session_create_outcome_unknown", "session_create_unconfirmed", "session_create_rejected",
		"waiting_for_environment", "waiting_for_queued_session", "work_claim_evidence_conflict", "work_claim_outcome_unknown",
		"unexpected_queued_session", "work_secret_unavailable", "work_acknowledgement_unknown",
		"work_acknowledgement_pending", "sandbox_identity_unconfirmed", "sandbox_start_pending", "sandbox_claim_secret_missing",
		"waiting_for_provider_connection", "sandbox_lost", "sandbox_observation_unavailable",
		"invalid_provider_result", "provider_identity_unconfirmed", "provider_observation_unavailable",
		"provider_session_terminal", "inspection_quiescence_unavailable", "inspection_quiescence_pending",
		"claim_recovery_unverified", "cleanup_session_identity_unknown", "cleanup_work_identity_unknown",
		"session_cleanup_pending", "work_cleanup_pending", "sandbox_cleanup_pending",
		"attempt_ended_before_completion", "attempt_ended_before_connection",
		"sandbox_pod_pending", "sandbox_pod_observation_unavailable", "sandbox_unschedulable",
		"sandbox_image_pull_failed", "sandbox_container_config_error", "sandbox_container_start_failed",
		"sandbox_container_terminated", "sandbox_not_ready", "sandbox_create_forbidden", "sandbox_create_invalid",
		"workspace_exec_forbidden", "workspace_helper_failed", "workspace_helper_invalid_response",
		"workspace_helper_identity_missing", "workspace_preparation_pending":
		return reason
	default:
		return "other"
	}
}
