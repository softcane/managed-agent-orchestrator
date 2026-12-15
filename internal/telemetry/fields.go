// Package telemetry defines the operational log fields shared by the HTTP API
// and Temporal workers.
package telemetry

import (
	"context"
	"log/slog"
	"regexp"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"go.temporal.io/sdk/activity"
	"k8s.io/apimachinery/pkg/util/validation"
)

var (
	taskIDPattern       = regexp.MustCompile(`^team-[a-f0-9]{64}$`)
	assignmentIDPattern = regexp.MustCompile(`^member-[a-f0-9]{32}$`)
	executionIDPattern  = regexp.MustCompile(`^execution-[a-f0-9]{32}$`)
	commandIDPattern    = regexp.MustCompile(`^command-[a-f0-9]{32}$`)
	workflowIDPattern   = regexp.MustCompile(`^mao-[a-f0-9]{64}(/work/(execution|member)-[a-f0-9]{32}/[0-9]{1,19})?$`)
	runIDPattern        = regexp.MustCompile(`^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$`)
	activityIDPattern   = regexp.MustCompile(`^[0-9]{1,19}$`)
)

// TaskAttrs returns application-generated identity fields. An unrecognized ID
// can come from an untrusted route or payload and is omitted.
func TaskAttrs(namespace, taskID string) []slog.Attr {
	if len(validation.IsDNS1123Label(namespace)) != 0 {
		return nil
	}
	attrs := []slog.Attr{slog.String("namespace", namespace)}
	if taskIDPattern.MatchString(taskID) {
		attrs = append(attrs, slog.String("task_id", taskID),
			slog.String("temporal_workflow_id", durable.TemporalWorkflowID(namespace, taskID)))
	}
	return attrs
}

// AssignmentAttrs returns the logical assignment and versioned execution IDs.
func AssignmentAttrs(assignment, execution string) []slog.Attr {
	var attrs []slog.Attr
	if assignmentIDPattern.MatchString(assignment) {
		attrs = append(attrs, slog.String("assignment_id", assignment))
	}
	if executionIDPattern.MatchString(execution) {
		attrs = append(attrs, slog.String("execution_id", execution))
	}
	return attrs
}

// CommandAttrs permits only the receipt ID and recognized command kinds.
func CommandAttrs(id, kind string) []slog.Attr {
	var attrs []slog.Attr
	if commandIDPattern.MatchString(id) {
		attrs = append(attrs, slog.String("command_id", id))
	}
	switch kind {
	case "pause", "cancel", "resume", "answer", "cleanup":
		attrs = append(attrs, slog.String("command_kind", kind))
	}
	return attrs
}

// RunAttrs returns server-assigned Temporal execution identity.
func RunAttrs(workflowID, runID, activityID string, attempt int32) []slog.Attr {
	var attrs []slog.Attr
	if workflowIDPattern.MatchString(workflowID) {
		attrs = append(attrs, slog.String("temporal_execution_id", workflowID))
	}
	if runIDPattern.MatchString(runID) {
		attrs = append(attrs, slog.String("temporal_run_id", runID))
	}
	if activityIDPattern.MatchString(activityID) {
		attrs = append(attrs, slog.String("temporal_activity_id", activityID))
	}
	if attempt > 0 {
		attrs = append(attrs, slog.Int("attempt", int(attempt)))
	}
	return attrs
}

// ActivityRunAttrs returns the SDK identity when called inside an activity.
func ActivityRunAttrs(ctx context.Context) []slog.Attr {
	if !activity.IsActivity(ctx) {
		return nil
	}
	info := activity.GetInfo(ctx)
	return RunAttrs(info.WorkflowExecution.ID, info.WorkflowExecution.RunID, info.ActivityID, info.Attempt)
}

// LogAttrs emits an application event when operational logging is configured.
func LogAttrs(ctx context.Context, logger *slog.Logger, level slog.Level, event string, attrs ...slog.Attr) {
	if logger != nil {
		logger.LogAttrs(ctx, level, event, attrs...)
	}
}
