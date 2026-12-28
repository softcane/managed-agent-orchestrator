package temporalstate

import (
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
	"github.com/stretchr/testify/require"
)

func TestDelegationPreservesFrozenRecoveryPolicy(t *testing.T) {
	s, _ := recoveryState()
	s.Graph.Workflow.Roles = []task.Role{{Name: "solver", Fallback: &task.Fallback{
		ProfileName: "backup", Binding: task.Binding{Provider: "anthropic", AgentID: "approved"}, MaxAttempts: 2, Allow: []string{},
	}}}
	next := clone(s.Graph)
	next.Members = []workflow.Member{{
		ID: "worker", Role: "solver", ExecutionID: "first", Attempt: 1, State: task.Accepted,
		Workflow: task.Workflow{Role: "solver", Binding: next.FrozenBindings["solver"], Fallback: next.Workflow.Roles[0].Fallback},
	}}
	require.True(t, preservesWorkflowGraph(s.Graph, next))
	for name, change := range map[string]func(*workflow.Member){
		"primary":      func(m *workflow.Member) { m.Workflow.Binding.AgentID = "changed" },
		"destination":  func(m *workflow.Member) { m.Workflow.Fallback.Binding.AgentID = "changed" },
		"grant":        func(m *workflow.Member) { m.Workflow.Fallback.Allow = []string{"Input"} },
		"limit":        func(m *workflow.Member) { m.Workflow.Fallback.MaxAttempts++ },
		"omission":     func(m *workflow.Member) { m.Workflow.Fallback = nil },
		"unknown role": func(m *workflow.Member) { m.Role = "other" },
	} {
		t.Run(name, func(t *testing.T) {
			bad := clone(next)
			change(&bad.Members[0])
			require.False(t, preservesWorkflowGraph(s.Graph, bad))
		})
	}
}

func TestTerminalRecoveryIntentSurvivesGraphUpdate(t *testing.T) {
	for _, cause := range []string{"provider_session_terminal", "worker_stopped", "work_secret_unavailable"} {
		before := workflow.Member{ID: "lead", ExecutionID: "first", State: task.Closed, StopRequested: true, RecoveryRequested: true, RecoveryCause: cause}
		after := before
		after.RecoveryRequested = false
		require.Equal(t, cause == "work_secret_unavailable", preservesMember(before, after), cause)
	}
}
