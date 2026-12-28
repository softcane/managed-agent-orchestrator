package temporalstate

import (
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
	"github.com/stretchr/testify/require"
)

func TestPortableReplacementCommit(t *testing.T) {
	s, now := recoveryState()
	source := task.Binding{Provider: "openai", ProfileName: "primary", Mode: task.CustomerManaged, WorkerScope: "trusted"}
	target := task.Binding{Provider: "anthropic", ProfileName: "backup", Mode: task.ProviderHosted}
	spec := s.Graph.Workflow
	spec.Binding = source
	spec.Fallback = &task.Fallback{ProfileName: "backup", Binding: target, MaxAttempts: 2, Allow: []string{"Results"}}
	s.Graph.Workflow = spec
	m := workflow.Member{ID: "lead", Role: "coordinator", Text: "private", Workflow: spec, ExecutionID: "old", Attempt: 1, Materialized: true,
		StopRequested: true, State: task.Closed, SessionID: "native", RecoveryRequested: true, RecoveryCause: "provider_session_terminal"}
	s.Graph.Members = []workflow.Member{m}
	child := task.Record{ID: "old", Namespace: s.Graph.Namespace, ParentID: s.Graph.ID, WorkItemID: m.ID, Attempt: 1, SessionID: m.SessionID,
		Workflow: spec, State: task.Closed, StopRequested: true, RuntimeTerminal: true, ComputeAttempted: true,
		Worker: task.WorkerReceipt{WorkerID: "owner", Sequence: 2, State: "stopped"}}
	s.Executions[child.ID] = child
	_, err := s.apply(Request{Kind: "lock", ID: s.Graph.ID, Owner: "writer", Until: now.Add(time.Minute)}, now)
	require.NoError(t, err)
	next := clone(s.Graph)
	n := workflow.PortableReplacement(next, next.Members[0])
	n.PriorExecutions = []workflow.ExecutionRef{{Provider: source.Provider, ProfileName: source.ProfileName, ID: m.ExecutionID, Attempt: m.Attempt, SessionID: m.SessionID, RecoveryCause: m.RecoveryCause}}
	n.ExecutionID, n.Attempt, n.State = "new", 2, task.Accepted
	n.Materialized, n.StopRequested, n.RecoveryRequested = false, false, false
	n.RecoveryCause, n.SessionID = "", ""
	next.Members[0] = n
	next.State = "running"
	apply := func(state *State, graph workflow.Record, at time.Time) error {
		_, err := state.apply(Request{Kind: "graph", Owner: "writer", Revision: s.Graph.Revision, Graph: &graph}, at)
		return err
	}
	for name, mutate := range map[string]func(*task.Record){
		"no terminal evidence": func(c *task.Record) { c.RuntimeTerminal = false },
		"changed environment":  func(c *task.Record) { c.RuntimeEnvironmentID = "other" },
		"no stop":              func(c *task.Record) { c.StopRequested = false },
		"stale worker":         func(c *task.Record) { c.Worker.State = "running" },
		"missing ack":          func(c *task.Record) { c.Worker.WorkerID = "" },
		"other account":        func(c *task.Record) { c.Workflow.Binding.Account = "other" },
		"unsettled tool": func(c *task.Record) {
			c.PodToolRecovery = map[string][]task.InterruptedTool{"pod": {{Attempted: true}}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			state := clone(*s)
			bad := state.Executions["old"]
			mutate(&bad)
			state.Executions["old"] = bad
			require.Error(t, apply(&state, next, now))
			require.Equal(t, "old", state.Graph.Members[0].ExecutionID)
		})
	}
	state := clone(*s)
	delete(state.Executions, "old")
	state.Graph.Members[0].Materialized = false
	require.Error(t, apply(&state, next, now))
	state = clone(*s)
	state.Durable.DesiredState = durable.Cancelled
	require.Error(t, apply(&state, next, now))
	require.Error(t, apply(s, next, next.Deadline))
	for _, mutate := range []func(*workflow.Member){
		func(m *workflow.Member) { m.Workflow.Binding.Account = "unapproved" },
		func(m *workflow.Member) { m.Workflow.Fallback.Allow = append(m.Workflow.Fallback.Allow, "Input") },
		func(m *workflow.Member) { m.Continuation = "private" },
		func(m *workflow.Member) { m.Checkpoint.Deadline = now },
	} {
		bad := clone(next)
		mutate(&bad.Members[0])
		require.Error(t, apply(s, bad, now))
	}
	require.NoError(t, apply(s, next, now))
	restarted := clone(*s)
	require.Equal(t, target, restarted.Graph.Members[0].Workflow.Binding)
	require.Equal(t, "old", restarted.Graph.Members[0].Checkpoint.FromExecution)
	require.Equal(t, source, restarted.Executions["old"].Workflow.Binding)
	require.Error(t, apply(&restarted, s.Receipt, now))
}
