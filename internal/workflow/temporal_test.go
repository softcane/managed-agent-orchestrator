package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

type allowedAttempt struct{ err error }

func (a allowedAttempt) AttemptAllowed(context.Context, string, string, string, int64) error {
	return a.err
}

type temporalExecutionStore struct {
	fixtureExecutionStore
	creates int
}

func (s *temporalExecutionStore) Create(_ context.Context, r task.Record) (task.Record, error) {
	if old, ok := s.records[r.ID]; ok {
		return old, nil
	}
	s.creates++
	s.records[r.ID] = r
	return r, nil
}

func temporalRecord() Record {
	return Record{ID: "team", Namespace: "research", ExecutionBackend: "temporal", State: "running", WorkRevision: 1, Deadline: time.Now().Add(time.Hour), Workflow: task.Workflow{ContractVersion: task.DeadlineContract, Timeout: time.Hour}, Members: []Member{{ID: "lead", ExecutionID: executionID("lead", 1), Attempt: 1, Role: "coordinator", State: task.Accepted, Workflow: task.Workflow{Binding: task.Binding{TimeoutSeconds: 60}}}}}
}

func TestHoldRecoveryIsFencedMetadataAndPreservesEvidence(t *testing.T) {
	t.Parallel()
	r := temporalRecord()
	r.Members[0].State = task.Closed
	r.Members[0].SessionID = "original-session"
	r.Members[0].ResultID = "original-result"
	r.Results = []ResultRef{{ID: "original-result", MemberID: r.Members[0].ID}}
	store := &fixtureWorkflowStore{saved: r}
	engine := Engine{store: store, Now: time.Now}
	m := r.Members[0]
	if err := engine.HoldRecovery(t.Context(), r.Namespace, r.ID, m.ID, "stale"); !errors.Is(err, task.ErrConflict) {
		t.Fatal("stale recovery annotation accepted")
	}
	if store.saves != 0 {
		t.Fatal("stale recovery annotation changed graph")
	}
	if err := engine.HoldRecovery(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID); err != nil {
		t.Fatal(err)
	}
	saved := store.saved.Members[0]
	if saved.Reason != "replacement_capacity_exhausted" || saved.State != task.Closed || saved.ExecutionID != m.ExecutionID || saved.Attempt != m.Attempt || saved.SessionID != m.SessionID || saved.ResultID != m.ResultID || len(store.saved.Results) != 1 {
		t.Fatal("recovery hold changed identities or published fabricated evidence")
	}
	if err := engine.HoldRecovery(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID); err != nil {
		t.Fatal(err)
	}
	if store.saves != 1 {
		t.Fatal("idempotent recovery annotation rewrote graph")
	}
	store.saved.Members[0].State = task.Running
	if err := engine.HoldRecovery(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID); !errors.Is(err, task.ErrConflict) {
		t.Fatal("live execution received closed recovery annotation")
	}
}

func TestTemporalOwnershipAndAttemptFence(t *testing.T) {
	t.Parallel()
	r := temporalRecord()
	store := &fixtureWorkflowStore{saved: r}
	engine := Engine{store: store, Now: time.Now}

	for _, operation := range []struct {
		name string
		call func() error
	}{
		{name: "advance", call: func() error { return engine.AdvanceMember(t.Context(), r.Namespace, r.ID, "lead", "old-execution") }},
		{name: "tools", call: func() error { return engine.ProcessTools(t.Context(), r.Namespace, r.ID, "lead", "old-execution") }},
		{name: "cleanup", call: func() error { return engine.CleanupMember(t.Context(), r.Namespace, r.ID, "lead", "old-execution") }},
	} {
		t.Run(operation.name, func(t *testing.T) {
			if err := operation.call(); !errors.Is(err, task.ErrConflict) {
				t.Fatalf("stale attempt accepted: %v", err)
			}
		})
	}
	if store.saves != 0 {
		t.Fatal("stale attempt changed the graph")
	}
	store.saved.ExecutionBackend = ""
	if _, err := engine.Snapshot(t.Context(), r.Namespace, r.ID); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("temporal adopted legacy record: %v", err)
	}
}

func TestTemporalMemberMaterializationIsBoundedAndGuarded(t *testing.T) {
	t.Parallel()
	r := temporalRecord()
	r.Members = append(r.Members, Member{ID: "worker", ExecutionID: executionID("worker", 1), Attempt: 1})
	store := &fixtureWorkflowStore{saved: r}
	executions := &temporalExecutionStore{fixtureExecutionStore: fixtureExecutionStore{records: map[string]task.Record{}}}
	engine := Engine{store: store, executions: executions, Now: time.Now, Authority: allowedAttempt{err: task.ErrConflict}}
	m := r.Members[0]
	if err := engine.AdvanceMember(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("revoked attempt permitted: %v", err)
	}
	if executions.creates != 0 {
		t.Fatal("revoked attempt created an execution")
	}
	engine.Authority = allowedAttempt{}
	if err := engine.AdvanceMember(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID); err != nil {
		t.Fatal(err)
	}
	if executions.creates != 1 || store.saved.Members[1].Materialized {
		t.Fatal("one member operation scheduled another member")
	}
	child := executions.records[m.ExecutionID]
	if child.WorkItemID != m.ID || child.Attempt != 1 || child.ExecutionBackend != "temporal" {
		t.Fatal("attempt lost logical identity or backend")
	}
}

func TestReplacementRequiresCleanupAndRetainsOldIdentity(t *testing.T) {
	t.Parallel()
	r := temporalRecord()
	m := &r.Members[0]
	m.Materialized = true
	m.SessionID = "old-session"
	m.SandboxName = "old-sandbox"
	m.State = task.Running
	oldExecution := m.ExecutionID
	store := &fixtureWorkflowStore{saved: r}
	executions := fixtureExecutionStore{records: map[string]task.Record{oldExecution: {ID: oldExecution, State: task.Running}}}
	engine := Engine{store: store, executions: executions, Now: time.Now}
	if err := engine.ReplaceMember(t.Context(), r.Namespace, r.ID, m.ID, oldExecution, "Saved continuation"); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("active replacement allowed: %v", err)
	}
	store.saved.Members[0].State = task.Closed
	store.saved.Members[0].StopRequested = true
	if err := engine.ReplaceMember(t.Context(), r.Namespace, r.ID, m.ID, oldExecution, "Saved continuation"); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("unconfirmed cleanup allowed: %v", err)
	}
	executions.records[oldExecution] = task.Record{ID: oldExecution, State: task.Closed}
	if err := engine.ReplaceMember(t.Context(), r.Namespace, r.ID, m.ID, oldExecution, "Saved continuation"); err != nil {
		t.Fatal(err)
	}
	next := store.saved.Members[0]
	if next.Attempt != 2 || next.ExecutionID == oldExecution || next.SessionID != "" || next.Materialized || len(next.PriorExecutions) != 1 {
		t.Fatal("replacement did not isolate the new attempt")
	}
	prior := next.PriorExecutions[0]
	if prior.ID != oldExecution || prior.SessionID != "old-session" || prior.SandboxName != "old-sandbox" {
		t.Fatal("replacement lost prior cleanup identity")
	}
	if err := engine.ProcessTools(t.Context(), r.Namespace, r.ID, m.ID, oldExecution); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("replaced attempt can publish: %v", err)
	}
}

func TestAnswerRetryPreservesOriginalCorrelatedDelivery(t *testing.T) {
	t.Parallel()
	r := temporalRecord()
	store := &fixtureWorkflowStore{saved: r}
	engine := Engine{store: store, Now: time.Now}
	for range 2 {
		if err := engine.Answer(t.Context(), r.Namespace, r.ID, "lead", "question-1", "Use the narrower scope.", "command-1"); err != nil {
			t.Fatal(err)
		}
	}
	if len(store.saved.Deliveries) != 1 || store.saved.WorkRevision != 2 {
		t.Fatal("answer retry duplicated a delivery")
	}
	if err := engine.Answer(t.Context(), r.Namespace, r.ID, "lead", "question-1", "Different answer", "command-1"); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("changed answer accepted: %v", err)
	}
}

func TestReplacementPreservesUncertaintyAndTransfersPendingResponses(t *testing.T) {
	t.Parallel()
	r := temporalRecord()
	m := &r.Members[0]
	m.State = task.Closed
	m.StopRequested = true
	m.Materialized = true
	m.AwaitingResponse = true
	oldID := m.ExecutionID
	r.Actions = []Action{{ID: "tool-action", MemberID: m.ID, ExecutionID: oldID, ReplyAttempted: true, Held: true, Reason: "reply_outcome_unknown"}}
	r.Deliveries = []Delivery{{ID: "peer-message", SenderID: "worker", RecipientID: m.ID, RecipientExecutionID: oldID, Attempted: true, RequiresResponse: true, Message: task.Message{ID: "peer-message", Text: "Please address the objection."}}}
	store := &fixtureWorkflowStore{saved: r}
	engine := Engine{store: store, executions: fixtureExecutionStore{records: map[string]task.Record{oldID: {ID: oldID, State: task.Closed}}}, Now: time.Now}
	if err := engine.ReplaceMember(t.Context(), r.Namespace, r.ID, m.ID, oldID, "Read the preserved evidence."); err != nil {
		t.Fatal(err)
	}
	saved := store.saved
	if !saved.Actions[0].Retired || saved.Actions[0].ReplyConfirmed || !saved.Actions[0].Held {
		t.Fatal("uncertain old reply was misrepresented as confirmed")
	}
	if len(saved.Deliveries) != 2 || saved.Deliveries[0].Confirmed || saved.Deliveries[0].SupersededBy != saved.Deliveries[1].ID {
		t.Fatal("old delivery did not retain uncertainty and link replacement")
	}
	replacement := saved.Deliveries[1]
	if replacement.Attempted || replacement.Confirmed || !replacement.RequiresResponse || replacement.RecipientID != m.ID {
		t.Fatal("replacement response request was incorrectly settled")
	}
	if !unconfirmedInbound(saved, m.ID) {
		t.Fatal("replacement silently discarded outstanding response")
	}
	if err := validateResponses(saved, m.ID, []string{saved.Deliveries[0].ID}); err == nil {
		t.Fatal("superseded response ID remained authoritative")
	}
}

func TestAnswerQueuesWhileRecipientPausedThenMovesToReplacement(t *testing.T) {
	t.Parallel()
	r := temporalRecord()
	m := &r.Members[0]
	m.State = task.Closed
	m.StopRequested = true
	m.SessionID = "closed-session"
	m.Materialized = true
	oldID := m.ExecutionID
	store := &fixtureWorkflowStore{saved: r}
	engine := Engine{store: store, Now: time.Now, executions: fixtureExecutionStore{records: map[string]task.Record{oldID: {ID: oldID, State: task.Closed}}}}
	if err := engine.WaitMember(t.Context(), r.Namespace, r.ID, m.ID, oldID); err != nil {
		t.Fatal(err)
	}
	if !store.saved.Members[0].WaitingForAnswer {
		t.Fatal("human wait cause was not preserved")
	}
	for range 2 {
		if err := engine.Answer(t.Context(), r.Namespace, r.ID, m.ID, "question", "Continue now.", "answer-command"); err != nil {
			t.Fatal(err)
		}
	}
	if len(store.saved.Deliveries) != 1 {
		t.Fatal("answer retry duplicated queued delivery")
	}
	if err := engine.Deliver(t.Context(), r.Namespace, r.ID); err != nil {
		t.Fatal(err)
	}
	queued := store.saved.Deliveries[0]
	if queued.Attempted || queued.Held || queued.Confirmed {
		t.Fatal("queued answer was incorrectly treated as an attempted native delivery")
	}
	if err := engine.ReplaceMember(t.Context(), r.Namespace, r.ID, m.ID, oldID, "Restore saved context."); err != nil {
		t.Fatal(err)
	}
	if len(store.saved.Deliveries) != 2 || store.saved.Deliveries[0].SupersededBy != store.saved.Deliveries[1].ID {
		t.Fatal("replacement did not retain and transfer the queued answer")
	}
	if store.saved.Members[0].WaitingForAnswer {
		t.Fatal("replacement retained a resolved human wait marker")
	}
}

type endingRuntime struct{ task.Runtime }

func (endingRuntime) ValidateBinding(task.Binding) error                      { return nil }
func (endingRuntime) Close(context.Context, task.CreateRequest, string) error { return nil }

func (s *temporalExecutionStore) Save(_ context.Context, r task.Record, expected int64) (task.Record, error) {
	if s.records[r.ID].Revision != expected {
		return task.Record{}, task.ErrConflict
	}
	r.Revision++
	s.records[r.ID] = r
	return r, nil
}
func (*temporalExecutionStore) TryLock(context.Context, string) (func() error, bool, error) {
	return func() error { return nil }, true, nil
}

func TestClosedAttemptRetainsSavedResultWithoutClaimingNativeReply(t *testing.T) {
	t.Parallel()
	r := temporalRecord()
	r.CompletedRevision = r.WorkRevision
	m := &r.Members[0]
	m.Materialized = true
	m.State = task.Running
	m.SessionID = "session"
	m.ResultID = "saved-result"
	m.Outcome = "success"
	m.Workflow.Binding.Mode = task.Hosted
	r.Actions = []Action{{ID: "result-action", MemberID: m.ID, ExecutionID: m.ExecutionID, ReplyAttempted: true, Held: true, Reason: "reply_outcome_unknown"}}
	child := task.Record{ID: m.ExecutionID, WorkItemID: m.ID, Attempt: m.Attempt, ExecutionBackend: "temporal", Namespace: r.Namespace, State: task.Running, Workflow: m.Workflow, SessionID: m.SessionID, Deadline: time.Now().Add(-time.Second)}
	executions := &temporalExecutionStore{fixtureExecutionStore: fixtureExecutionStore{records: map[string]task.Record{child.ID: child}}}
	executor, err := task.NewEngine(executions, endingRuntime{}, nilCompute{})
	if err != nil {
		t.Fatal(err)
	}
	store := &fixtureWorkflowStore{saved: r}
	engine := Engine{store: store, executions: executions, executor: executor, Authority: allowedAttempt{}, Now: time.Now}
	if err := engine.AdvanceMember(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID); err != nil {
		t.Fatal(err)
	}
	saved := store.saved
	if saved.Members[0].State != task.Closed || saved.Members[0].ResultID != "saved-result" || saved.Members[0].RecoveryRequested {
		t.Fatal("saved result was discarded or unnecessarily repeated")
	}
	if !saved.Actions[0].Retired || saved.Actions[0].ReplyConfirmed || !saved.Actions[0].Held {
		t.Fatal("cleanup confused transport retirement with confirmed native delivery")
	}
}

type fencedCleanupGraph struct {
	Store
	record  Record
	commits int
}

func (s *fencedCleanupGraph) Get(context.Context, string, string) (Record, error) {
	return copyGraph(s.record), nil
}
func (s *fencedCleanupGraph) Save(_ context.Context, r Record, expected int64) (Record, error) {
	if s.record.Revision != expected {
		return Record{}, task.ErrConflict
	}
	r.Revision++
	s.record = copyGraph(r)
	return copyGraph(r), nil
}
func (s *fencedCleanupGraph) Commit(_ context.Context, _ Record, _ int64, results []Result) (Record, error) {
	if len(results) != 0 {
		s.commits++
	}
	return Record{}, task.ErrConflict
}
func (*fencedCleanupGraph) TryLock(context.Context, string) (func() error, bool, error) {
	return func() error { return nil }, true, nil
}
func copyGraph(r Record) Record {
	raw, _ := json.Marshal(r)
	var cloned Record
	_ = json.Unmarshal(raw, &cloned)
	return cloned
}

type preparationRuntime struct{ task.Runtime }

func (preparationRuntime) ValidateBinding(task.Binding) error { return nil }
func (preparationRuntime) Observe(context.Context, task.CreateRequest, string, task.Claim) (task.Observation, error) {
	return task.Observation{}, nil
}

type readinessCompute struct{ ready bool }

func (c *readinessCompute) Ensure(context.Context, task.Record) (task.SandboxObservation, error) {
	return task.SandboxObservation{Name: "sandbox", UID: "sandbox-uid", Ready: c.ready}, nil
}
func (*readinessCompute) Delete(context.Context, task.Record) (bool, error) {
	return false, task.ErrUnavailable
}

type preparationTools struct {
	calls int
	err   error
	check func(context.Context, string, string, string, string)
}

func (*preparationTools) Validate(context.Context, Record, Member, task.ToolCall) error { return nil }
func (*preparationTools) HandleTool(context.Context, string, string, string, int64, string, task.ToolCall) (string, error) {
	return "", nil
}
func (p *preparationTools) PrepareExecution(ctx context.Context, namespace, id, memberID, executionID string) error {
	p.calls++
	if p.check != nil {
		p.check(ctx, namespace, id, memberID, executionID)
	}
	return p.err
}

func TestExecutionPreparationWaitsForComputeAndRetriesSameIdentity(t *testing.T) {
	t.Parallel()
	r := temporalRecord()
	m := &r.Members[0]
	m.Materialized = true
	m.SessionID = "session"
	m.State = task.Launching

	m.Workflow.Binding.Provider = "openai"
	m.Workflow.Binding.Mode = task.SelfHosted
	r.Members = append(r.Members, Member{ID: "independent", State: task.Accepted, Attempt: 1, ExecutionID: "independent-execution"})
	child := task.Record{ID: m.ExecutionID, WorkItemID: m.ID, Attempt: m.Attempt, ExecutionBackend: "temporal", Namespace: r.Namespace, State: task.Launching, Workflow: m.Workflow, SessionID: m.SessionID, ComputeAttempted: true, Deadline: time.Now().Add(time.Hour)}
	executions := &temporalExecutionStore{fixtureExecutionStore: fixtureExecutionStore{records: map[string]task.Record{child.ID: child}}}
	compute := &readinessCompute{}
	executor, err := task.NewEngine(executions, preparationRuntime{}, compute)
	if err != nil {
		t.Fatal(err)
	}
	store := &fixtureWorkflowStore{saved: r}
	preparation := &preparationTools{err: task.ErrUnavailable, check: func(ctx context.Context, namespace, id, memberID, executionID string) {
		if namespace != r.Namespace || id != r.ID || memberID != m.ID || executionID != child.ID {
			t.Fatal("preparation received a different execution identity")
		}
		if saved := executions.records[executionID]; saved.State != task.Running || saved.SandboxUID != "sandbox-uid" {
			t.Fatal("preparation preceded persisted compute readiness")
		}
		deadline, ok := ctx.Deadline()
		if !ok || time.Until(deadline) > 30*time.Second {
			t.Fatal("preparation has no bounded timeout")
		}
	}}
	engine := Engine{store: store, executions: executions, executor: executor, Tools: preparation, Authority: allowedAttempt{}, Now: time.Now}
	if err := engine.AdvanceMember(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID); err != nil {
		t.Fatal(err)
	}
	if preparation.calls != 0 || store.saved.Members[0].State != task.Launching {
		t.Fatal("preparation ran before compute was ready")
	}
	compute.ready = true
	if err := engine.AdvanceMember(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID); !errors.Is(err, task.ErrUnavailable) {
		t.Fatalf("preparation failure was lost: %v", err)
	}
	if preparation.calls != 1 || store.saved.Members[0].Reason != "workspace_preparation_pending" || executions.records[child.ID].RuntimeConnected {
		t.Fatal("failed preparation was presented as connected execution")
	}
	preparation.err = errors.Join(task.ErrUnavailable, task.ErrWorkspaceHelperFailed)
	if err := engine.AdvanceMember(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID); !errors.Is(err, task.ErrUnavailable) {
		t.Fatalf("classified preparation failure was lost: %v", err)
	}
	saved := store.saved.Members[0]
	if saved.Reason != "workspace_helper_failed" || saved.State != task.Running || saved.StopRequested || saved.RecoveryRequested {
		t.Fatalf("workspace failure changed the attempt lifecycle: %+v", saved)
	}
	preparation.err = nil
	if err := engine.AdvanceMember(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID); err != nil {
		t.Fatal(err)
	}
	if preparation.calls != 3 || executions.creates != 0 || len(executions.records) != 1 || store.saved.Members[1].Materialized {
		t.Fatal("preparation retry changed execution identity or scheduled independent work")
	}
}

type interruptedMaterializationGraph struct {
	*fencedCleanupGraph
	failOnce bool
}

func (s *interruptedMaterializationGraph) Save(ctx context.Context, r Record, expected int64) (Record, error) {
	if s.failOnce && r.Members[0].Materialized {
		s.failOnce = false
		return Record{}, task.ErrConflict
	}
	return s.fencedCleanupGraph.Save(ctx, r, expected)
}

type creatingRuntime struct {
	task.Runtime
	creates      int
	beforeCreate func()
}

func (*creatingRuntime) ValidateBinding(task.Binding) error { return nil }
func (r *creatingRuntime) Create(context.Context, task.CreateRequest) (task.Session, error) {
	if r.beforeCreate != nil {
		r.beforeCreate()
	}
	r.creates++
	return task.Session{ID: "created-session"}, nil
}

func TestCommittedChildRepairsMaterializationBeforeProviderMutation(t *testing.T) {
	t.Parallel()
	r := temporalRecord()
	r.Members[0].Workflow.Binding.Mode = task.Hosted
	m := r.Members[0]
	store := &interruptedMaterializationGraph{fencedCleanupGraph: &fencedCleanupGraph{record: copyGraph(r)}, failOnce: true}
	executions := &temporalExecutionStore{fixtureExecutionStore: fixtureExecutionStore{records: make(map[string]task.Record)}}
	runtime := &creatingRuntime{beforeCreate: func() {
		if !store.record.Members[0].Materialized {
			t.Fatal("provider create preceded repaired concurrency projection")
		}
	}}
	executor, err := task.NewEngine(executions, runtime, nilCompute{})
	if err != nil {
		t.Fatal(err)
	}
	engine := Engine{store: store, executions: executions, executor: executor, Authority: allowedAttempt{}, Now: time.Now}
	if err := engine.AdvanceMember(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("injected post-admission interruption not observed: %v", err)
	}
	if executions.creates != 1 || runtime.creates != 0 || store.record.Members[0].Materialized {
		t.Fatal("first operation did not isolate committed child from failed projection")
	}
	if err := engine.AdvanceMember(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID); err != nil {
		t.Fatal(err)
	}
	if executions.creates != 1 || runtime.creates != 1 || !store.record.Members[0].Materialized {
		t.Fatal("restart did not repair the original child without duplicate creation")
	}
}

func TestUnstartedSuspensionPreservesAttemptAndTaskDeadline(t *testing.T) {
	t.Parallel()
	r := temporalRecord()
	m := r.Members[0]
	m.Workflow.Binding.Mode = task.Hosted
	r.Members[0] = m
	acceptedAt := time.Now().UTC()
	store := &fixtureWorkflowStore{saved: r}
	executions := &temporalExecutionStore{fixtureExecutionStore: fixtureExecutionStore{records: make(map[string]task.Record)}}
	runtime := &creatingRuntime{}
	executor, err := task.NewEngine(executions, runtime, nilCompute{})
	if err != nil {
		t.Fatal(err)
	}
	engine := Engine{store: store, executions: executions, executor: executor, Authority: allowedAttempt{}, Now: func() time.Time { return acceptedAt }}
	// Admission reserves one logical attempt but does not start the session clock.
	if err := engine.AdvanceMember(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID); err != nil {
		t.Fatal(err)
	}
	parked, err := engine.SuspendUnstarted(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID)
	if err != nil || !parked {
		t.Fatalf("unstarted attempt not parked: parked=%t err=%v", parked, err)
	}
	engine.Authority = allowedAttempt{err: task.ErrConflict}
	if err := engine.AdvanceMember(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("paused attempt advanced: %v", err)
	}
	if !store.saved.Members[0].UnstartedSuspended || store.saved.Members[0].StopRequested || runtime.creates != 0 {
		t.Fatal("pause consumed an attempt or dispatched native work")
	}
	resumedAt := acceptedAt.Add(10 * time.Minute)
	engine.Now = func() time.Time { return resumedAt }
	executor.Now = engine.Now
	if err := engine.ClearUnstartedSuspensions(t.Context(), r.Namespace, r.ID); err != nil {
		t.Fatal(err)
	}
	engine.Authority = allowedAttempt{}
	if err := engine.AdvanceMember(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID); err != nil {
		t.Fatal(err)
	}
	child := executions.records[m.ExecutionID]
	if child.State != task.Running || child.Attempt != 1 || runtime.creates != 1 || !child.Deadline.Equal(r.Deadline) {
		t.Fatal("human waiting changed the original task deadline or attempt identity")
	}
	if store.saved.Members[0].UnstartedSuspended || len(store.saved.Members[0].PriorExecutions) != 0 {
		t.Fatal("resume replaced unstarted work")
	}
}

func TestUnstartedSuspensionRefusesDispatchedCreate(t *testing.T) {
	t.Parallel()
	r := temporalRecord()
	m := r.Members[0]
	executions := fixtureExecutionStore{records: map[string]task.Record{m.ExecutionID: {ID: m.ExecutionID, WorkItemID: m.ID, Attempt: m.Attempt, ExecutionBackend: "temporal", State: task.Creating, CreateAttempted: true}}}
	store := &fixtureWorkflowStore{saved: r}
	engine := Engine{store: store, executions: executions, Now: time.Now}
	parked, err := engine.SuspendUnstarted(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID)
	if err != nil || parked || store.saved.Members[0].UnstartedSuspended {
		t.Fatal("uncertain create was treated as safely unstarted")
	}
}

func TestDeadlineContractReplacementExceedsOldAttemptCapWithoutRenewingDeadline(t *testing.T) {
	t.Parallel()
	r := temporalRecord()
	r.Workflow.ContractVersion = task.DeadlineContract

	r.Workflow.Policy = &task.Policy{}
	m := &r.Members[0]
	m.State, m.StopRequested = task.Closed, true
	m.Attempt, m.ExecutionID = 10, executionID(m.ID, 10)
	oldID := m.ExecutionID
	store := &fixtureWorkflowStore{saved: r}
	executions := &temporalExecutionStore{fixtureExecutionStore: fixtureExecutionStore{records: map[string]task.Record{}}}
	e := Engine{store: store, executions: executions, Now: time.Now, Authority: allowedAttempt{}}
	if err := e.ReplaceMember(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID, "Use recorded publication"); err != nil {
		t.Fatal(err)
	}
	m = &store.saved.Members[0]
	if m.Attempt != 11 || m.ExecutionID == oldID || len(m.PriorExecutions) != 1 {
		t.Fatal("replacement lost attempt generation or history")
	}
	if err := e.AdvanceMember(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID); err != nil {
		t.Fatal(err)
	}
	child := executions.records[m.ExecutionID]
	if !child.Deadline.Equal(r.Deadline) || child.Attempt != 11 || child.ParentID != r.ID {
		t.Fatal("replacement execution did not inherit original task deadline and identity")
	}

	e.Now = func() time.Time { return r.Deadline }
	if err := e.Answer(t.Context(), r.Namespace, r.ID, m.ID, "question", "Late answer", "command"); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("answer accepted after deadline: %v", err)
	}
	if err := e.AdvanceMember(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("work admitted after deadline: %v", err)
	}
	if err := e.RequestExpiry(t.Context(), r.Namespace, r.ID); err != nil || !store.saved.StopRequested || store.saved.Reason != "deadline_reached" {
		t.Fatalf("expiry was not recorded with cleanup pending: reason=%s error=%v", store.saved.Reason, err)
	}
}

func TestDeadlineContractMessageRecoveryRetainsOriginWithoutNesting(t *testing.T) {
	t.Parallel()
	r := temporalRecord()
	r.Workflow.ContractVersion = task.DeadlineContract
	addressee := r.Members[0].ID
	const originalBody = "Distinct original message body"
	const originalID = "original-message"
	r.Deliveries = []Delivery{{
		ID: originalID, RecipientID: addressee, SenderID: "worker", RequiresResponse: true,
		Message: task.Message{ID: originalID, Text: applicationMessageText(originalID, originalBody, true)},
	}}
	store := &fixtureWorkflowStore{saved: r}
	e := Engine{store: store, executions: fixtureExecutionStore{}, Now: time.Now}
	previousID := originalID
	for replacement := range 12 {
		m := &store.saved.Members[0]
		m.State, m.StopRequested = task.Closed, true
		if err := e.ReplaceMember(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID, "Use recorded publication"); err != nil {
			t.Fatal(err)
		}
		last := store.saved.Deliveries[replacement+1]
		if last.ID == previousID || last.OriginDeliveryID != originalID ||
			strings.Count(last.Message.Text, "Application message ID:") != 1 ||
			strings.Count(last.Message.Text, originalBody) != 1 ||
			strings.Contains(last.Message.Text, previousID) {
			t.Fatalf("replacement %d regenerated an ambiguous envelope: %+v", replacement, last)
		}
		if store.saved.Deliveries[replacement].SupersededBy != last.ID {
			t.Fatal("prior delivery lost its exact supersession evidence")
		}
		previousID = last.ID
	}
}

type nilCompute struct{ task.Compute }
