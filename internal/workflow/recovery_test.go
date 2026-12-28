package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

type recoveryCatalog struct {
	admissionCatalog
	profiles map[string]task.Binding
}

func (c recoveryCatalog) ResolveProfile(_ context.Context, _, name string) (task.Binding, error) {
	b, ok := c.profiles[name]
	if !ok {
		return task.Binding{}, task.ErrNotFound
	}
	return b, nil
}

type portableRuntime struct {
	fixtureRuntime
	creates   []task.CreateRequest
	closed    []string
	failClose bool
}

func (*portableRuntime) Capabilities(task.Binding) task.Capabilities {
	return task.Capabilities{Cancellation: true, Recovery: true}
}
func (*portableRuntime) ValidateBinding(task.Binding) error { return nil }
func (p *portableRuntime) Create(_ context.Context, r task.CreateRequest) (task.Session, error) {
	p.creates = append(p.creates, r)
	return task.Session{ID: "native-" + r.TaskID}, nil
}
func (p *portableRuntime) Observe(_ context.Context, _ task.CreateRequest, _ string, _ task.Claim) (task.Observation, error) {
	return task.Observation{Connected: true, Failed: len(p.creates) == 1}, nil
}
func (p *portableRuntime) Close(_ context.Context, _ task.CreateRequest, id string) error {
	if p.failClose {
		return task.ErrUnknown
	}
	p.closed = append(p.closed, id)
	return nil
}

func TestPortableRecovery(t *testing.T) {
	for _, providers := range [][]string{{"openai", "anthropic"}, {"anthropic", "openai"}} {
		for _, role := range []string{"coordinator", "researcher"} {
			t.Run(providers[0]+"-"+role, func(t *testing.T) {
				ctx := t.Context()
				source := task.Binding{Mode: task.ProviderHosted, Provider: providers[0], ProfileName: "first", AgentID: "initial"}
				dest := task.Binding{Mode: task.ProviderHosted, Provider: providers[1], ProfileName: "backup", AgentID: "approved", ProviderConfig: "private-adapter-snapshot"}
				f := &task.Fallback{ProfileName: "backup", MaxAttempts: 2, Allow: []string{"Results"}, ResultNames: []string{"summary"}}
				spec := task.Workflow{Name: "research", Binding: source, Timeout: time.Hour, OutputKinds: map[string]string{"report": "text"}, Fallback: f,
					Roles: []task.Role{{Name: "researcher", ProfileName: "first", Instructions: "Analyze the findings", Fallback: f, OutputKinds: map[string]string{"analysis": "text"}}}}
				catalog := recoveryCatalog{admissionCatalog{spec: spec}, map[string]task.Binding{"backup": dest, "first": source}}
				runtime := &portableRuntime{}
				service, err := NewService(&admissionStore{}, catalog, runtime)
				if err != nil {
					t.Fatal(err)
				}
				service.DisableSandbox = true
				r, _, err := service.StartTemporal(ctx, "ns", "key", "caller", task.Input{Workflow: "research", Text: "private-goal", Checkout: []string{}})
				if err != nil {
					t.Fatal(err)
				}
				if strings.Contains(r.Members[0].Text, dest.ProviderConfig) {
					t.Fatal("provider configuration escaped into team instructions")
				}
				delete(catalog.profiles, "backup")
				deadline := r.Deadline
				store := &terminalWorkerGraph{fixtureWorkflowStore: &fixtureWorkflowStore{}}
				executions := &temporalExecutionStore{fixtureExecutionStore: fixtureExecutionStore{records: map[string]task.Record{}}}
				engine, err := NewEngine(store, executions, runtime, nil)
				if err != nil {
					t.Fatal(err)
				}
				engine.Authority = allowedAttempt{}
				engine.Tools = &preparationTools{}
				if role != "coordinator" {
					_, _, err := engine.delegate(&r, r.Members[0], "job", `{"role":"researcher","text":"private-goal","repositories":[]}`)
					if err != nil {
						t.Fatal(err)
					}
				}
				old := r.Members[len(r.Members)-1]
				result := Result{ID: "accepted", TaskID: r.ID, Namespace: r.Namespace, MemberID: old.ID, Outcome: "success", WorkKey: "private-goal", Limitations: "source-data", Outputs: []Output{{Name: "summary", Kind: "text", Content: "approved-summary"}, {Name: "source", Kind: "text", Content: "source-data"}}}
				store.result = result
				r.Results = []ResultRef{resultRef(result)}
				store.saved = r
				advance := func(m Member) {
					t.Helper()
					if err := engine.AdvanceMember(ctx, r.Namespace, r.ID, m.ID, m.ExecutionID); err != nil {
						t.Fatal(err)
					}
				}
				advance(old)
				advance(old)
				advance(old)
				if err := engine.ProcessTools(ctx, r.Namespace, r.ID, old.ID, old.ExecutionID); err != nil {
					t.Fatal(err)
				}
				runtime.failClose = true
				cleanup := func() {
					t.Helper()
					if err := engine.CleanupMember(ctx, r.Namespace, r.ID, old.ID, old.ExecutionID); err != nil {
						t.Fatal(err)
					}
				}
				replace := func() error {
					return engine.ReplaceMember(ctx, r.Namespace, r.ID, old.ID, old.ExecutionID, "unsafe-resume-text")
				}
				cleanup()
				if err := replace(); !errors.Is(err, task.ErrConflict) || len(runtime.creates) != 1 {
					t.Fatal("unknown close allowed a replacement")
				}
				runtime.failClose = false
				cleanup()
				if err := replace(); err != nil {
					t.Fatalf("replace: %v", err)
				}
				// Restart from serialized state before the next dispatch.
				raw, err := json.Marshal(store.saved)
				if err != nil {
					t.Fatal(err)
				}
				store.saved = Record{}
				if err := json.Unmarshal(raw, &store.saved); err != nil {
					t.Fatal(err)
				}
				next := store.saved.Members[len(r.Members)-1]
				if next.Checkpoint == nil || next.Attempt != 2 || next.ID != old.ID || !next.Checkpoint.Deadline.Equal(deadline) || !slices.Equal(next.Checkpoint.ResultIDs, []string{result.ID}) || len(runtime.creates) != 1 || len(runtime.closed) != 1 {
					t.Fatal("checkpoint was not durably selected before dispatch")
				}
				advance(next)
				advance(next)
				sent := runtime.creates[1]
				if sent.Workflow.Binding.AgentID != "approved" || sent.Workflow.Binding.Provider != providers[1] || !strings.Contains(sent.Text, result.ID) || strings.Contains(sent.Text, "private-goal") || strings.Contains(sent.Text, "unsafe-resume-text") {
					t.Fatal("destination input violated the frozen approval")
				}
				if !executions.records[next.ExecutionID].Deadline.Equal(deadline) {
					t.Fatal("renewed deadline")
				}
				body, _, err := engine.effect(ctx, &store.saved, next, "read", task.ToolCall{Name: "workflow_read_result", Arguments: `{"result_id":"accepted"}`})
				if err != nil || !strings.Contains(body, "approved-summary") || strings.Contains(body, "source-data") {
					t.Fatal("named output filtering failed")
				}
				for _, call := range []task.ToolCall{{Name: "workflow_read_message", Arguments: `{"message_id":"old"}`}, {Name: "workflow_evidence", Arguments: `{"kind":"plans"}`}, {Name: "workflow_message"}, {Name: "workflow_review"}, {Name: "workflow_delegate"}} {
					if _, _, err := engine.effect(ctx, &store.saved, next, "deny", call); err == nil {
						t.Fatalf("unexpected access to %s", call.Name)
					}
				}
				if strings.Contains(statusPage(store.saved, next.ID, 0), "private-goal") || strings.Contains(encode(next.VisibleResults(store.saved.Results)), "private-goal") {
					t.Fatal("unapproved delegation data leaked through result references")
				}
				next.Workflow.Fallback.Allow = nil
				if _, _, err := engine.effect(ctx, &store.saved, next, "deny", task.ToolCall{Name: "workflow_read_result", Arguments: `{"result_id":"accepted"}`}); err == nil {
					t.Fatal("known result ID authorized a read")
				}
				if err := engine.AdvanceMember(ctx, r.Namespace, r.ID, old.ID, old.ExecutionID); !errors.Is(err, task.ErrConflict) {
					t.Fatal("stale execution advanced")
				}
			})
		}
	}
}

func TestPortableRecoveryBlocks(t *testing.T) {
	m := Member{ID: "lead", ExecutionID: "old", Attempt: 1, StopRequested: true, State: task.Closed, Workflow: task.Workflow{Fallback: &task.Fallback{ProfileName: "backup", Binding: task.Binding{ProfileName: "backup", Provider: "anthropic"}, MaxAttempts: 2}}}
	for _, tc := range []struct {
		name, want string
		alter      func(*Record, *Member)
	}{
		{"disabled", "fallback_disabled", func(_ *Record, m *Member) { m.Workflow.Fallback = nil }},
		{"cancel", "recovery_shutdown_unverified", func(r *Record, _ *Member) { r.StopRequested = true }},
		{"retained", "recovery_shutdown_unverified", func(_ *Record, m *Member) { m.ResourcesRetained = true }},
		{"limit", "execution_attempts_exhausted", func(_ *Record, m *Member) { m.Attempt++ }},
		{"effect", "recovery_effect_unresolved", func(r *Record, m *Member) { r.Actions = []Action{{ExecutionID: m.ExecutionID, ReplyAttempted: true}} }},
		{"git", "recovery_data_denied", func(r *Record, _ *Member) { r.Repositories = map[string]task.RepositorySnapshot{"source": {}} }},
		{"message", "recovery_data_denied", func(r *Record, m *Member) { r.Deliveries = []Delivery{{RecipientID: m.ID}} }},
		{"ambiguous-message", "recovery_effect_unresolved", func(r *Record, m *Member) { r.Deliveries = []Delivery{{RecipientID: m.ID, Attempted: true}} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := Record{}
			current := m
			tc.alter(&r, &current)
			if got := RecoveryBlock(r, current); got != tc.want {
				t.Fatalf("got %q want %q", got, tc.want)
			}
		})
	}
}

func TestRecoveryPolicyAdmission(t *testing.T) {
	primary := task.Binding{Mode: task.ProviderHosted, Provider: "openai", ProfileName: "first"}
	for _, tt := range []struct {
		name   string
		target task.Binding
		allow  []string
		wantOK bool
	}{
		{"no implicit permissions", task.Binding{Mode: task.ProviderHosted, Provider: "anthropic"}, nil, false},
		{"explicit grant of no data", task.Binding{Mode: task.ProviderHosted, Provider: "anthropic"}, []string{}, true},
		{"same provider", task.Binding{Mode: task.ProviderHosted, Provider: "openai"}, []string{"Input"}, false},
		{"unavailable sandbox", task.Binding{Mode: task.OrchestratorManaged, Provider: "anthropic"}, []string{"Workspace"}, false},
		{"external queue", task.Binding{Mode: task.CustomerManaged, Provider: "anthropic"}, []string{"Input"}, false},
		{"unsupported grant", task.Binding{Mode: task.ProviderHosted, Provider: "anthropic"}, []string{"Everything"}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			target := tt.target
			target.ProfileName = "backup"
			spec := task.Workflow{Name: "research", Binding: primary, Timeout: time.Hour, OutputKinds: map[string]string{"brief": "text"},
				Fallback: &task.Fallback{ProfileName: target.ProfileName, MaxAttempts: 2, Allow: tt.allow}}
			catalog := recoveryCatalog{admissionCatalog{spec: spec}, map[string]task.Binding{target.ProfileName: target}}
			runtime := &portableRuntime{}
			store := &admissionStore{}
			service, err := NewService(store, catalog, runtime)
			if err != nil {
				t.Fatal(err)
			}
			service.DisableSandbox = true
			_, created, err := service.StartTemporal(t.Context(), "research", "key", "caller", task.Input{Workflow: "research", Text: "private", Checkout: []string{}})
			if created != tt.wantOK || (err == nil) != tt.wantOK || len(runtime.creates) > 0 {
				t.Fatalf("created=%t, admission error=%v, sessions=%d", created, err, len(runtime.creates))
			}
		})
	}
}

func TestEphemeralWorkerRecoveryRequiresConfirmedLoss(t *testing.T) {
	for _, tt := range []struct {
		name, reason, volume    string
		enabled, terminal, want bool
	}{
		{"ephemeral", "sandbox_container_terminated", "", true, true, true},
		{"persistent", "sandbox_container_terminated", "retained", true, true, false},
		{"unconfirmed", "sandbox_lost", "", true, true, false},
		{"still running", "sandbox_container_terminated", "", true, false, false},
		{"local repair", "sandbox_container_terminated", "", false, true, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			m := Member{RecoveryRequested: true}
			if tt.enabled {
				m.Workflow.Fallback = &task.Fallback{ProfileName: "backup"}
			}
			child := task.Record{
				RuntimeTerminal: tt.terminal, Reason: tt.reason, SandboxUID: "owned",
				Workflow:     task.Workflow{Binding: task.Binding{Mode: task.OrchestratorManaged}},
				WorkspacePod: &task.PodIdentity{UID: "old", WorkspaceUID: tt.volume},
			}
			syncMember(&m, child)
			if m.PortableRecovery() != tt.want {
				t.Fatalf("portable recovery = %v, want %v", m.PortableRecovery(), tt.want)
			}
		})
	}
}
