package temporalexec

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"go.temporal.io/sdk/temporal"
)

func TestActivityDiagnosticsCorrelateAssignmentAndExcludeRawFailures(t *testing.T) {
	t.Parallel()
	const privateError = "raw provider error with secret key and https://private-provider.example"
	var output bytes.Buffer
	a := &Activities{Logger: slog.New(slog.NewJSONHandler(&output, nil))}
	input := MemberInput{
		Task:        TaskInput{Namespace: "research", TaskID: "team-" + strings.Repeat("a", 64)},
		MemberID:    "member-" + strings.Repeat("b", 32),
		ExecutionID: "execution-" + strings.Repeat("c", 32),
	}
	raw := errors.New(privateError)
	success := a.observeMember(activityAdvance, func(context.Context, MemberInput) error {
		return nil
	})
	for range 5 {
		if err := success(t.Context(), input); err != nil {
			t.Fatal(err)
		}
	}
	if output.Len() != 0 {
		t.Fatal("routine success produced a diagnostic")
	}
	fail := a.observeMember(activityAdvance, func(context.Context, MemberInput) error {
		return temporal.NewNonRetryableApplicationError(privateError, "unresolved", raw)
	})
	if err := fail(t.Context(), input); err == nil {
		t.Fatal("observer swallowed the failure")
	}
	if strings.Contains(output.String(), privateError) {
		t.Fatal("activity diagnostics exposed a synthetic secret")
	}
	var event map[string]any
	if err := json.Unmarshal(output.Bytes(), &event); err != nil {
		t.Fatal(err)
	}
	if event["msg"] != "activity_failed" || event["reason"] != "unresolved" ||
		event["operation"] != activityAdvance || event["namespace"] != input.Task.Namespace ||
		event["task_id"] != input.Task.TaskID || event["assignment_id"] != input.MemberID ||
		event["execution_id"] != input.ExecutionID ||
		event["temporal_workflow_id"] != durable.TemporalWorkflowID(input.Task.Namespace, input.Task.TaskID) {
		t.Fatalf("incorrect activity failure diagnostics: %v", event)
	}
}

func TestAssignmentRegistrationLogsOnlyNewAttempt(t *testing.T) {
	t.Parallel()
	a, state, g := newActivitiesFixture(t)
	var output bytes.Buffer
	a.Logger = slog.New(slog.NewJSONHandler(&output, nil))
	state.record.ID = "team-" + strings.Repeat("a", 64)
	g.record.ID = state.record.ID
	g.record.Members[0].ID = "member-" + strings.Repeat("b", 32)
	g.record.Members[0].ExecutionID = "execution-" + strings.Repeat("c", 32)
	input := MemberInput{
		Task:     TaskInput{Namespace: state.record.Namespace, TaskID: state.record.ID},
		MemberID: g.record.Members[0].ID, ExecutionID: g.record.Members[0].ExecutionID,
	}
	if err := a.Advance(t.Context(), input); err != nil {
		t.Fatal(err)
	}
	if err := a.Advance(t.Context(), input); err != nil {
		t.Fatal(err)
	}
	if strings.Count(output.String(), `"msg":"assignment_registered"`) != 1 ||
		!strings.Contains(output.String(), input.MemberID) {
		t.Fatalf("incorrect assignment registration diagnostics: %s", output.String())
	}
}

func TestWorkerFailureSignalIsSticky(t *testing.T) {
	t.Parallel()
	w := &Workers{failed: make(chan struct{})}
	select {
	case <-w.Failed():
		t.Fatal("new worker was marked failed")
	default:
	}
	w.onFatalError(task.ErrUnavailable)
	w.onFatalError(task.ErrUnavailable)
	select {
	case <-w.Failed():
	default:
		t.Fatal("fatal worker error did not mark the worker set failed")
	}
}
