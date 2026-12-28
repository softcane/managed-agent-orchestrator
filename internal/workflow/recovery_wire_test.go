package workflow

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/anthropic"
	"github.com/softcane/managed-agent-orchestrator/internal/openai"
	"github.com/softcane/managed-agent-orchestrator/internal/provider"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/test/team/sim"
	"github.com/stretchr/testify/require"
)

type researchTransport struct{ sim.Simulator }

func (s *researchTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body != nil {
		defer func() { _ = req.Body.Close() }()
	}
	response := httptest.NewRecorder()
	s.ServeHTTP(response, req)
	return response.Result(), nil
}

func (s *researchTransport) fixture(t *testing.T, path string, input, output any) {
	t.Helper()
	data, err := json.Marshal(input)
	require.NoError(t, err)
	method := http.MethodPost
	if input == nil {
		method = http.MethodGet
	}
	req := httptest.NewRequestWithContext(t.Context(), method, "/fixture/"+path, bytes.NewReader(data))
	response := httptest.NewRecorder()
	s.ServeHTTP(response, req)
	require.Contains(t, []int{200, 204}, response.Code)
	if output != nil {
		require.NoError(t, json.Unmarshal(response.Body.Bytes(), output))
	}
}

type researchStore struct {
	*admissionStore
	results map[string]Result
}

func (s *researchStore) Commit(ctx context.Context, r Record, rev int64, results []Result) (Record, error) {
	for _, result := range results {
		if _, ok := s.results[result.ID]; ok {
			return Record{}, task.ErrConflict
		}
		s.results[result.ID] = result
	}
	return s.Save(ctx, r, rev)
}
func (s *researchStore) Result(_ context.Context, ns, id, key string) (Result, error) {
	result, ok := s.results[key]
	if !ok || result.Namespace != ns || result.TaskID != id {
		return Result{}, task.ErrNotFound
	}
	return result, nil
}

// Drive the workflow engine through both production adapters. This test needs
// no server sockets. The integration journey additionally runs the scheduler.
func TestPortableRecoveryProviderEvidence(t *testing.T) {
	for _, reverse := range []bool{false, true} {
		primary := task.Binding{Mode: task.ProviderHosted, Provider: "openai", ProfileName: "openai", Account: "primary", AgentID: "openai_researcher", EnvironmentID: "template_researcher"}
		backup := task.Binding{Mode: task.ProviderHosted, Provider: "anthropic", ProfileName: "claude", Account: "claude", AgentID: "claude_researcher", EnvironmentID: "fixture_cloud"}
		if reverse {
			primary, backup = backup, primary
		}
		t.Run(primary.Provider+"-to-"+backup.Provider, func(t *testing.T) {
			t.Run("coordinator", func(t *testing.T) { runProviderRecovery(t, primary, backup, false) })
			t.Run("analyst", func(t *testing.T) { runProviderRecovery(t, primary, backup, true) })
		})
	}
}

func runProviderRecovery(t *testing.T, primary, backup task.Binding, delegated bool) {
	ctx := t.Context()
	native := &researchTransport{}
	client := &http.Client{Transport: native}
	const host = "https://provider.fixture.invalid"
	oa, err := openai.New(openai.Config{BaseURL: host, HTTPClient: client, APIKey: sim.OpenAIKey, Account: "primary"})
	require.NoError(t, err)
	claude, err := anthropic.New(anthropic.Config{BaseURL: host, HTTPClient: client, APIKey: sim.ClaudeKey, Account: "claude"})
	require.NoError(t, err)
	registry, err := provider.New([]provider.Account{{Provider: "openai", Name: "primary", Runtime: oa}, {Provider: "anthropic", Name: "claude", Runtime: claude}})
	require.NoError(t, err)
	spec := task.Workflow{Name: "research", Binding: primary, Timeout: time.Hour, OutputKinds: map[string]string{"brief": "text"},
		Fallback: &task.Fallback{ProfileName: backup.ProfileName, MaxAttempts: 2, Allow: []string{"Results"}, ResultNames: []string{"brief"}}}
	if delegated {
		spec.OutputKinds["source"] = "text"
		spec.Roles = []task.Role{{Name: "analyst", ProfileName: primary.ProfileName, Instructions: "Analyze the saved brief.",
			OutputKinds: map[string]string{"finding": "text"}, CloseAfterResult: true, Fallback: spec.Fallback}}
		spec.RequiredWork = []task.WorkItem{{Key: "analysis", Role: "analyst"}}
		spec.Fallback = nil
		if backup.Provider == "openai" {
			spec.Binding = backup
		}
	}
	catalog := recoveryCatalog{admissionCatalog{spec: spec}, map[string]task.Binding{primary.ProfileName: primary, backup.ProfileName: backup}}
	store := &researchStore{admissionStore: &admissionStore{}, results: map[string]Result{}}
	service, err := NewService(store, catalog, registry)
	require.NoError(t, err)
	service.DisableSandbox = true
	r, _, err := service.StartTemporal(ctx, "research", "request", "caller", task.Input{Workflow: "research", Text: "private-source", Checkout: []string{}})
	require.NoError(t, err)
	records := &temporalExecutionStore{fixtureExecutionStore: fixtureExecutionStore{records: map[string]task.Record{}}}
	engine, err := NewEngine(store, records, registry, nil)
	require.NoError(t, err)
	engine.Authority = allowedAttempt{}
	engine.Tools = &preparationTools{}
	start := func(index int) Member {
		t.Helper()
		m := store.saved.Members[index]
		for range 3 {
			require.NoError(t, engine.AdvanceMember(ctx, r.Namespace, r.ID, m.ID, m.ExecutionID))
		}
		require.True(t, records.records[m.ExecutionID].RuntimeConnected)
		return store.saved.Members[index]
	}
	call := func(m Member, id, name string, args map[string]any) {
		t.Helper()
		native.fixture(t, "call", map[string]any{"session": m.SessionID, "call": sim.Call{ID: id, Name: name, Arguments: args}}, nil)
		require.NoError(t, engine.ProcessTools(ctx, r.Namespace, r.ID, m.ID, m.ExecutionID))
		require.NoError(t, engine.Reply(ctx, r.Namespace, r.ID))
		last := store.saved.Actions[len(store.saved.Actions)-1]
		require.Equal(t, id, last.Reply.Call.ID)
		require.False(t, last.Reply.IsError, last.Reply.Content)
		require.True(t, last.ReplyConfirmed)
	}
	coordinator := start(0)
	outputs := []map[string]string{{"name": "brief", "kind": "text", "content": "approved-facts"}}
	if delegated {
		outputs = append(outputs, map[string]string{"name": "source", "kind": "text", "content": "private-original"})
	}
	call(coordinator, "draft", "workflow_result", map[string]any{
		"outcome": "success", "complete_task": false, "limitations": "private-notes", "outputs": outputs,
	})
	draft := store.saved.Results[0].ID
	first, index := coordinator, 0
	if delegated {
		call(coordinator, "assign", "workflow_delegate", map[string]any{"role": "analyst", "work_key": "analysis", "text": "private-delegation", "dependencies": []string{draft}, "repositories": []string{}})
		index = 1
		first = start(index)
		require.Equal(t, coordinator.ID, first.ParentMemberID)
		native.fixture(t, "native-activity", map[string]string{"session": first.SessionID, "environment_id": first.RuntimeEnvironmentID, "state": "active"}, nil)
	}
	require.Equal(t, primary.Provider, first.Workflow.Binding.Provider)
	native.fixture(t, "native-activity", map[string]string{"session": first.SessionID, "state": "failed"}, nil)
	require.NoError(t, engine.AdvanceMember(ctx, r.Namespace, r.ID, first.ID, first.ExecutionID))
	require.NoError(t, engine.ProcessTools(ctx, r.Namespace, r.ID, first.ID, first.ExecutionID))
	require.True(t, store.saved.Members[index].RecoveryRequested)
	require.NoError(t, engine.CleanupMember(ctx, r.Namespace, r.ID, first.ID, first.ExecutionID))
	require.NoError(t, engine.ReplaceMember(ctx, r.Namespace, r.ID, first.ID, first.ExecutionID, "private-resume"))
	second := start(index)
	require.Equal(t, first.ID, second.ID)
	require.Equal(t, int64(2), second.Attempt)
	require.Len(t, second.PriorExecutions, 1)
	require.Equal(t, first.ExecutionID, second.PriorExecutions[0].ID)
	require.NotEqual(t, first.ExecutionID, second.ExecutionID)
	require.NotEqual(t, first.SessionID, second.SessionID)
	require.NotNil(t, second.Checkpoint)
	require.Equal(t, first.ExecutionID, second.Checkpoint.FromExecution)
	require.Equal(t, r.Deadline, second.Checkpoint.Deadline)
	require.Empty(t, second.Checkpoint.Unresolved)
	call(second, "read", "workflow_read_result", map[string]any{"result_id": draft})
	var sessions []sim.Session
	native.fixture(t, "sessions", nil, &sessions)
	require.Len(t, sessions, index+2)
	require.True(t, sessions[index].Deleted)
	destination := sessions[index+1]
	require.Equal(t, second.SessionID, destination.ID)
	require.Equal(t, backup.Provider, destination.Provider)
	require.Contains(t, destination.Input, draft)
	require.NotContains(t, destination.Input, "private-")
	read := destination.Replies["read"].Content
	require.NotContains(t, read, "private-")
	var visible Result
	require.NoError(t, json.Unmarshal([]byte(read), &visible))
	require.Equal(t, draft, visible.ID)
	require.Len(t, visible.Outputs, 1)
	require.Equal(t, "brief", visible.Outputs[0].Name)
	require.Equal(t, "approved-facts", visible.Outputs[0].Content)
	finisher, reference := second, draft
	want := sim.Stats{Creates: 2, Deletes: 2, Replies: 3, Peak: 1}
	if delegated {
		require.Equal(t, coordinator.ExecutionID, store.saved.Members[0].ExecutionID)
		require.Equal(t, coordinator.ID, second.ParentMemberID)
		require.Equal(t, []string{draft}, second.Dependencies)
		call(second, "finding", "workflow_result", map[string]any{"outcome": "success", "complete_task": false, "references": []string{draft}, "outputs": []map[string]string{{"name": "finding", "kind": "text", "content": "analysis"}}})
		require.NoError(t, engine.Deliver(ctx, r.Namespace, r.ID))
		require.Len(t, store.saved.Deliveries, 1)
		delivery := store.saved.Deliveries[0]
		require.True(t, DeliveryReceived(store.saved, delivery))
		require.Equal(t, coordinator.ExecutionID, delivery.RecipientExecutionID)
		require.Equal(t, second.ID, delivery.SenderID)
		reference = store.saved.Members[index].ResultID
		require.NotEmpty(t, reference)
		require.Contains(t, delivery.Message.Text, reference)
		require.NoError(t, engine.CleanupMember(ctx, r.Namespace, r.ID, second.ID, second.ExecutionID))
		finisher = coordinator
		want = sim.Stats{Creates: 3, Deletes: 3, Replies: 5, Sends: 1, Peak: 2}
	}
	final := []map[string]string{{"name": "brief", "kind": "text", "content": "final analysis"}}
	if delegated {
		final = append(final, map[string]string{"name": "source", "kind": "text", "content": "withheld"})
		require.Len(t, store.results[draft].Outputs, 2)
		require.Equal(t, "private-original", store.results[draft].Outputs[1].Content)
	}
	call(finisher, "finish", "workflow_result", map[string]any{
		"outcome": "success", "complete_task": true, "references": []string{reference}, "outputs": final,
	})
	require.True(t, store.saved.HasCurrentFinalResult())
	require.NoError(t, engine.CleanupMember(ctx, r.Namespace, r.ID, finisher.ID, finisher.ExecutionID))
	require.NoError(t, engine.Finalize(ctx, r.Namespace, r.ID))
	require.Len(t, store.results, index+2)
	require.Equal(t, "private-notes", store.results[draft].Limitations)
	var stats sim.Stats
	native.fixture(t, "stats", nil, &stats)
	require.Equal(t, want, stats)
}
