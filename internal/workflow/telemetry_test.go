package workflow

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

type observedRuntime struct{ creatingRuntime }

func (*observedRuntime) Observe(context.Context, task.CreateRequest, string, task.Claim) (task.Observation, error) {
	return task.Observation{Connected: true}, nil
}

func (*observedRuntime) Close(context.Context, task.CreateRequest, string) error {
	return nil
}

type observedCompute struct{ observation task.SandboxObservation }

func (c *observedCompute) Ensure(context.Context, task.Record) (task.SandboxObservation, error) {
	return c.observation, nil
}

func (*observedCompute) Delete(context.Context, task.Record) (bool, error) {
	return true, nil
}

func TestAssignmentTransitionLogsCommittedObservations(t *testing.T) {
	t.Parallel()
	r := temporalRecord()
	r.ID = "team-" + strings.Repeat("b", 64)
	m := &r.Members[0]
	m.ID = memberID(r.ID, "coordinator")
	m.ExecutionID = executionID(m.ID, 1)
	m.Workflow.Binding.Provider = "openai"
	m.Workflow.Binding.Mode = task.OrchestratorManaged

	store := &fixtureWorkflowStore{saved: copyGraph(r)}
	executions := &temporalExecutionStore{fixtureExecutionStore: fixtureExecutionStore{records: map[string]task.Record{}}}
	compute := &observedCompute{observation: task.SandboxObservation{Issue: task.SandboxImagePullFailed}}
	executor, err := task.NewEngine(executions, &observedRuntime{}, compute)
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	engine := Engine{
		store: store, executions: executions, executor: executor, Authority: allowedAttempt{},
		Logger: slog.New(slog.NewJSONHandler(&logs, nil)), Now: time.Now,
	}
	advance := func() {
		t.Helper()
		if err := engine.AdvanceMember(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID); err != nil {
			t.Fatal(err)
		}
	}

	advance() // Materialize the child.
	advance() // Create the provider session.
	advance() // Persist compute intent.
	advance() // Observe image pull failure.
	advance() // Repeat the identical observation.
	if store.saved.Members[0].Reason != "sandbox_image_pull_failed" {
		t.Fatal("image pull failure was not saved")
	}
	compute.observation = task.SandboxObservation{Name: "private-sandbox", UID: "private-sandbox-uid", Ready: true}
	advance() // Recover and observe the provider connection.
	advance() // Repeat the connected observation.
	if err := engine.CleanupMember(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID); err != nil {
		t.Fatal(err)
	}
	if err := engine.CleanupMember(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID); err != nil {
		t.Fatal(err)
	}

	lines := strings.Split(strings.TrimSpace(logs.String()), "\n")
	if len(lines) != 6 {
		t.Fatalf("got %d events, want six committed transitions: %s", len(lines), logs.String())
	}
	counts := make(map[string]int)
	for _, line := range lines {
		var event map[string]any
		if err := json.Unmarshal([]byte(line), &event); err != nil {
			t.Fatal(err)
		}
		if event["namespace"] != r.Namespace || event["task_id"] != r.ID ||
			event["assignment_id"] != m.ID || event["execution_id"] != m.ExecutionID ||
			event["temporal_workflow_id"] != durable.TemporalWorkflowID(r.Namespace, r.ID) || event["provider"] != "openai" {
			t.Fatalf("missing assignment correlation: %v", event)
		}
		switch {
		case event["reason"] == "sandbox_image_pull_failed":
			counts["bad image"]++
		case event["previous_state"] == "accepted" && event["state"] == "launching" && event["session_present"] == true:
			counts["session"]++
		case event["msg"] == "provider_connection_observed":
			counts["connection"]++
		case event["state"] == "closed" && event["resources_retained"] == false:
			counts["cleanup"]++
		}
	}
	for _, name := range []string{"bad image", "session", "connection", "cleanup"} {
		if counts[name] != 1 {
			t.Fatalf("got %d %s events, want one, logs: %s", counts[name], name, logs.String())
		}
	}
	for _, private := range []string{"created-session", "private-sandbox"} {
		if strings.Contains(logs.String(), private) {
			t.Fatal("assignment diagnostics exposed a native ID")
		}
	}
}

func TestAssignmentTransitionRedactsUnknownReasonAndProvider(t *testing.T) {
	t.Parallel()
	r := temporalRecord()
	store := &fixtureWorkflowStore{saved: copyGraph(r)}
	var logs bytes.Buffer
	engine := Engine{store: store, Now: time.Now, Logger: slog.New(slog.NewJSONHandler(&logs, nil))}
	const secret = "https://synthetic-secret.example/private-provider"
	before := assignmentStatus(r.Members[0])
	r.Members[0].Reason = secret
	r.Members[0].Workflow.Binding.Provider = secret
	if err := engine.saveAssignment(t.Context(), &r, 0, &before); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(logs.String(), secret) ||
		!strings.Contains(logs.String(), `"reason":"other"`) ||
		!strings.Contains(logs.String(), `"provider":"other"`) {
		t.Fatalf("unknown reason and provider were not safely classified: %s", logs.String())
	}
}

func TestAssignmentTransitionReportsSafeCreateFailure(t *testing.T) {
	t.Parallel()
	r := temporalRecord()
	store := &fixtureWorkflowStore{saved: copyGraph(r)}
	var logs bytes.Buffer
	engine := Engine{store: store, Now: time.Now, Logger: slog.New(slog.NewJSONHandler(&logs, nil))}
	before := assignmentStatus(r.Members[0])
	failure := task.SessionCreateFailure{Stage: "dispatch", HTTPStatus: 400, Category: "invalid_request", DefinitelyNotCreated: true}
	child := task.Record{State: task.Held, Reason: "session_create_rejected", CreateFailure: &failure}
	syncMember(&r.Members[0], child)
	if err := engine.saveAssignment(t.Context(), &r, 0, &before); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), `"reason":"session_create_rejected"`) ||
		!strings.Contains(logs.String(), `"create_http_status":400`) ||
		!strings.Contains(logs.String(), `"create_definitely_not_created":true`) ||
		!strings.Contains(logs.String(), `"create_stage":"dispatch"`) ||
		!strings.Contains(logs.String(), `"create_category":"invalid_request"`) {
		t.Fatalf("expected bounded creation diagnostics, got %s", logs.String())
	}
	child.State, child.Reason = task.Closed, ""
	syncMember(&r.Members[0], child)
	if r.Members[0].CreateFailure == nil || *r.Members[0].CreateFailure != failure {
		t.Fatal("closure lost creation diagnostics")
	}
	const unsafe = "raw-provider-error"
	invalid := failure
	invalid.Category = unsafe
	r.Members[0].CreateFailure = &invalid
	if err := engine.saveAssignment(t.Context(), &r, 0, &before); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(logs.String(), unsafe) {
		t.Fatal("invalid provider error reached transition logs")
	}
}

func TestAssignmentTransitionOmitsRejectedSave(t *testing.T) {
	t.Parallel()
	r := temporalRecord()
	store := &interruptedMaterializationGraph{
		fencedCleanupGraph: &fencedCleanupGraph{record: copyGraph(r)}, failOnce: true,
	}
	var logs bytes.Buffer
	engine := Engine{store: store, Now: time.Now, Logger: slog.New(slog.NewJSONHandler(&logs, nil))}
	before := assignmentStatus(r.Members[0])
	r.Members[0].Materialized = true
	if err := engine.saveAssignment(t.Context(), &r, 0, &before); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("injected save failure = %v, want conflict", err)
	}
	if logs.Len() != 0 {
		t.Fatal("rejected save emitted an assignment transition")
	}
}
