package temporalstate

import (
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	graph "github.com/softcane/managed-agent-orchestrator/internal/workflow"
	"github.com/stretchr/testify/require"
)

func recoveryState() (*State, time.Time) {
	// A replay occurs later than these recorded events. Validators must use the
	// supplied workflow clock rather than today's wall clock.
	now := time.Date(2020, 1, 1, 12, 0, 0, 0, time.UTC)
	spec := task.Workflow{
		Name: "recipe", UID: "template-uid", Generation: 1,
		ContractVersion: task.DeadlineContract, Timeout: time.Hour,
		Instructions: "Original instructions", OutputKinds: map[string]string{"answer": "text"},
	}
	record := graph.Record{
		ID: "task", Namespace: "team-a", State: "accepted", WorkRevision: 1,
		Workflow: spec, Text: "Original goal", CreatedAt: now, UpdatedAt: now,
		Deadline: now.Add(time.Hour), ExecutionBackend: durable.Backend,
		FrozenBindings: map[string]task.Binding{"solver": {AgentID: "agent-original"}},
	}
	return New(record, "original-digest"), now
}

func TestAdmissionSnapshotAndQueriesDoNotShareMutableState(t *testing.T) {
	s, _ := recoveryState()
	input := clone(s.Receipt)
	s = New(input, "digest")
	input.Workflow.OutputKinds["answer"] = "json"
	input.FrozenBindings["solver"] = task.Binding{AgentID: "replacement"}
	require.Equal(t, "text", s.Receipt.Workflow.OutputKinds["answer"])
	require.Equal(t, "agent-original", s.Graph.FrozenBindings["solver"].AgentID)
	response, err := s.read(Request{Kind: "receipt"})
	require.NoError(t, err)
	response.Graph.Workflow.OutputKinds["answer"] = "patch"
	require.Equal(t, "text", s.Receipt.Workflow.OutputKinds["answer"])
}

func TestStaleActivityCannotSaveOrReleaseReplacementLock(t *testing.T) {
	s, now := recoveryState()
	locked, err := s.apply(Request{Kind: "lock", ID: s.Graph.ID, Owner: "attempt-1", Until: now.Add(time.Second)}, now)
	require.NoError(t, err)
	require.True(t, locked.Found)
	next := clone(s.Graph)
	next.Reason = "late attempt"
	_, err = s.apply(Request{Kind: "graph", Owner: "attempt-1", Revision: 1, Graph: &next}, now.Add(2*time.Second))
	require.ErrorIs(t, err, task.ErrConflict)
	locked, err = s.apply(Request{Kind: "lock", ID: s.Graph.ID, Owner: "attempt-2", Until: now.Add(10 * time.Second)}, now.Add(2*time.Second))
	require.NoError(t, err)
	require.True(t, locked.Found)
	_, err = s.apply(Request{Kind: "unlock", ID: s.Graph.ID, Owner: "attempt-1"}, now.Add(3*time.Second))
	require.NoError(t, err)
	require.Equal(t, "attempt-2", s.Locks[s.Graph.ID].Owner)
	next.Reason = "current attempt"
	_, err = s.apply(Request{Kind: "graph", Owner: "attempt-2", Revision: 1, Graph: &next}, now.Add(4*time.Second))
	require.NoError(t, err)
	require.Equal(t, "current attempt", s.Graph.Reason)
	require.Empty(t, s.Receipt.Reason)
	for _, change := range []func(*graph.Record){
		func(r *graph.Record) { r.Workflow.Generation++ },
		func(r *graph.Record) { r.Workflow.Instructions = "Changed template" },
		func(r *graph.Record) { r.FrozenBindings["solver"] = task.Binding{AgentID: "different-agent"} },
	} {
		changed := clone(s.Graph)
		change(&changed)
		_, err := s.apply(Request{Kind: "graph", Owner: "attempt-2", Revision: s.Graph.Revision, Graph: &changed}, now.Add(5*time.Second))
		require.Error(t, err)
	}
}

func TestDurableValidationUsesRecordedWorkflowTime(t *testing.T) {
	s, now := recoveryState()
	next := clone(s.Durable)
	next.State = durable.Running
	_, err := s.apply(Request{Kind: "durable", Revision: next.Revision, Durable: &next}, now.Add(time.Second))
	require.NoError(t, err, "replaying before the saved deadline must not use wall time")
	before := clone(s.Durable)
	paused := clone(before)
	paused.DesiredState = durable.Paused
	_, err = s.apply(Request{Kind: "durable", Revision: before.Revision, Durable: &paused}, now.Add(2*time.Hour))
	require.ErrorIs(t, err, task.ErrConflict)
	require.Equal(t, before, s.Durable)
}

func TestSavedCommandReceiptCannotChange(t *testing.T) {
	s, now := recoveryState()
	next := clone(s.Durable)
	next.DesiredState = durable.Paused
	next.Commands = []durable.Command{{
		Receipt: durable.Receipt{ID: "pause", TaskID: s.Graph.ID, Namespace: s.Graph.Namespace, RequestID: "request-1", Kind: "pause", Actor: "api", State: durable.Saved, CreatedAt: now},
		Input:   durable.CommandInput{Kind: "pause"}, Digest: "digest", Sequence: 1, State: durable.Saved,
	}}
	_, err := s.apply(Request{Kind: "durable", Revision: next.Revision, Durable: &next}, now)
	require.NoError(t, err)
	original := clone(s.Durable)
	changed := clone(original)
	changed.Commands[0].Receipt.RequestID = "replacement-key"
	_, err = s.apply(Request{Kind: "durable", Revision: original.Revision, Durable: &changed}, now)
	require.ErrorIs(t, err, task.ErrInvalid)
	require.Equal(t, original, s.Durable)
}

func TestRejectedResultBatchCommitsNothing(t *testing.T) {
	s, now := recoveryState()
	s.Graph.Members = []graph.Member{{ID: "lead", Role: "coordinator", Attempt: 1, ExecutionID: "execution", Workflow: s.Graph.Workflow}}
	s.Durable.WorkItems = []durable.WorkItem{{ID: "lead", ActiveAttempt: 1, Attempts: []durable.Attempt{{Generation: 1, ExecutionID: "execution"}}}}
	s.Locks[s.Graph.ID] = Lock{Owner: "writer", Until: now.Add(time.Minute)}
	original := clone(s.Graph)
	next := clone(original)
	next.Results = []graph.ResultRef{
		{ID: "result-1", MemberID: "lead", Role: "coordinator", Outcome: "success"},
		{ID: "result-2", MemberID: "lead", Role: "coordinator", Outcome: "success"},
	}
	results := []graph.Result{
		{ID: "result-1", TaskID: "task", Namespace: "team-a", MemberID: "lead", Role: "coordinator", Outcome: "success"},
		{ID: "result-2", TaskID: "another-task", Namespace: "team-a", MemberID: "lead", Role: "coordinator", Outcome: "success"},
	}
	control := clone(*s)
	valid := clone(results)
	valid[1].TaskID = "task"
	_, err := control.apply(Request{Kind: "graph", Owner: "writer", Revision: original.Revision, Graph: &next, Results: valid}, now)
	require.NoError(t, err, "the complete valid batch must be accepted")
	require.Len(t, control.Results, 2)
	_, err = s.apply(Request{Kind: "graph", Owner: "writer", Revision: original.Revision, Graph: &next, Results: results}, now)
	require.ErrorIs(t, err, task.ErrInvalid)
	require.Empty(t, s.Results)
	require.Equal(t, original, s.Graph)
}
