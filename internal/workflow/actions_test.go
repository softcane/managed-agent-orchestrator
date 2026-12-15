package workflow

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

type fixtureRuntime struct {
	task.TeamRuntime
	calls map[string][]task.ToolCall
}

func (f fixtureRuntime) Verify(_ context.Context, binding task.Binding) (task.Binding, error) {
	return binding, nil
}

func (f fixtureRuntime) ListCalls(_ context.Context, _ task.CreateRequest, sessionID string) ([]task.ToolCall, error) {
	return f.calls[sessionID], nil
}

func TestCallsHoldOversizedArgumentsWithoutStoppingOtherMembers(t *testing.T) {
	t.Parallel()
	r := causalRecord()
	store := &fixtureWorkflowStore{}
	e := Engine{
		Now: time.Now, store: store, executions: fixtureExecutionStore{
			records: map[string]task.Record{"lead": {RuntimeConnected: true}, "worker": {RuntimeConnected: true}},
		},
		runtime: fixtureRuntime{
			calls: map[string][]task.ToolCall{
				"lead-session": {
					{ID: "too-large", Name: "workflow_status", Arguments: strings.Repeat("a", (1<<20)+1)},
				},
				"worker-session": {{ID: "status-check", Name: "workflow_status", Arguments: "{}"}},
			},
		},
	}
	if err := e.callsFor(t.Context(), &r, ""); err != nil {
		t.Fatalf("bad member call aborted the workflow scan: %v", err)
	}
	if store.saves == 0 || store.saved.Members[0].State != task.Held ||
		r.State != "held" || store.saved.StopRequested {
		t.Fatal("oversized call did not produce durable held evidence")
	}
	for _, a := range store.saved.Actions {
		if a.MemberID == "worker" && a.Reply.Call.ID == "status-check" && !a.Reply.IsError {
			return
		}
	}
	t.Fatal("another member's valid tool call did not progress")
}

func TestMessageRequiresMatchingConfirmedInboundDelivery(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		replyTo   string
		confirmed bool
		accepted  bool
	}{
		{name: "unrelated outgoing message", confirmed: true, accepted: true},
		{name: "wrong delivery identity", replyTo: "wrong", confirmed: true},
		{name: "delivery not confirmed", replyTo: "question"},
		{name: "confirmed inbound reply", replyTo: "question", confirmed: true, accepted: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			r := causalRecord()
			r.CompletedRevision = 0
			r.Members[1].AwaitingResponse = true
			r.Deliveries = []Delivery{inboundQuestion(tt.confirmed)}
			e := Engine{}
			args := map[string]any{"member_id": "lead", "text": "Reply text."}
			if tt.replyTo != "" {
				args["in_reply_to"] = tt.replyTo
			}
			_, _, err := e.message(&r, r.Members[1], "action", encode(args))
			if (err == nil) != tt.accepted {
				t.Fatalf("message error = %v, want acceptance %t", err, tt.accepted)
			}
			answered := tt.accepted && tt.replyTo == "question"
			if r.Deliveries[0].Responded != answered || r.Members[1].AwaitingResponse == answered {
				t.Fatal("reply changed pending state without causal authorization")
			}
			if tt.accepted {
				if len(r.Deliveries) != 2 || r.Deliveries[1].RequiresResponse == answered || r.WorkRevision != 2 {
					t.Fatal("accepted message did not update work and apply its default response policy")
				}
				header := "Response required: yes"
				if answered {
					header = "Response required: no"
				}
				delivery := r.Deliveries[1]
				if !strings.HasPrefix(delivery.Message.Text, "Application message ID: "+delivery.ID+"\n"+header+"\n") {
					t.Fatal("delivery omitted its application ID or response policy")
				}
			} else if len(r.Deliveries) != 1 {
				t.Fatal("invalid reply changed the outbox")
			}
		})
	}
}

func inboundQuestion(confirmed bool) Delivery {
	return Delivery{
		ID: "question", SenderID: "lead", RecipientID: "worker",
		Message:          task.Message{ID: "question", Text: "Update the calculation."},
		RequiresResponse: true, Confirmed: confirmed,
	}
}

func TestSameArgumentsPreservesNumbersAndRejectsDuplicateKeys(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name string
		a, b string
		want bool
	}{
		{name: "formatting and key order", a: `{"x":1,"nested":{"y":2}}`, b: `{ "nested": {"y": 2}, "x": 1 }`, want: true},
		{name: "large integer changed", a: `{"n":9007199254740992}`, b: `{"n":9007199254740993}`},
		{name: "integer above int64 changed", a: `{"n":900719925474099200000}`, b: `{"n":900719925474099200001}`},
		{name: "duplicate field", a: `{"n":2}`, b: `{"n":1,"n":2}`},
		{name: "nested duplicate field", a: `{"x":{"n":2}}`, b: `{"x":{"n":1,"n":2}}`},
		{name: "trailing JSON", a: `{"n":2}`, b: `{"n":2} {}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := sameArguments(test.a, test.b); got != test.want {
				t.Fatalf("sameArguments = %v, want %v", got, test.want)
			}
		})
	}
}

func TestChangedCallPersistsItsHoldWhenGraphIsAlreadyHeld(t *testing.T) {
	t.Parallel()
	r := temporalRecord()
	m := &r.Members[0]
	m.State, m.SessionID = task.Running, "lead-session"
	call := task.ToolCall{ID: "status", TurnID: "turn", Name: "workflow_status", Arguments: `{}`}
	id := "action-" + hash([]string{r.ID, m.ExecutionID, call.TurnID, call.ID})[:32]
	r.Actions = []Action{
		{ID: "unrelated-hold", Held: true, Reason: "reply_outcome_unknown"},
		{ID: id, MemberID: m.ID, ExecutionID: m.ExecutionID, Reply: task.ToolReply{Call: call, Content: "saved response"}},
	}
	r.State, r.Reason = "held", "reply_outcome_unknown"
	store := &fencedCleanupGraph{record: copyGraph(r)}
	call.Arguments = `{"offset":64}`
	e := Engine{
		Now: time.Now, store: store, Authority: allowedAttempt{},
		executions: fixtureExecutionStore{records: map[string]task.Record{m.ExecutionID: {RuntimeConnected: true}}},
		runtime:    fixtureRuntime{calls: map[string][]task.ToolCall{m.SessionID: {call}}},
	}
	if err := e.ProcessTools(t.Context(), r.Namespace, r.ID, m.ID, m.ExecutionID); err != nil {
		t.Fatal(err)
	}
	saved := store.record.Actions[1]
	if !saved.Held || saved.Reason != "tool_call_changed" || saved.Reply.Call.Arguments != `{}` || saved.Reply.Content != "saved response" {
		t.Fatalf("changed call did not persist its hold and preserve the original reply: %+v", saved)
	}
	if store.record.State != "held" || store.record.Reason != "reply_outcome_unknown" {
		t.Fatal("an unrelated hold was lost")
	}
}

func TestDeadlineContractAssignmentsKeepDependenciesAndIgnoreLegacyQuotas(t *testing.T) {
	t.Parallel()
	r := temporalRecord()
	r.Workflow.ContractVersion = task.DeadlineContract

	r.Workflow.Roles = []task.Role{
		{Name: "developer", DelegateRoles: []string{"tester"}},
		{Name: "tester", DependsOn: []string{"developer"}},
		{Name: "reviewer", DependsOn: []string{"tester"}},
		{Name: "documentation"},
	}
	r.Workflow.RequiredWork = []task.WorkItem{{Role: "developer", Key: "implementation"}, {Role: "reviewer", Key: "final-review"}}
	r.FrozenBindings = map[string]task.Binding{"developer": {}, "tester": {}, "reviewer": {}, "documentation": {}}
	e := Engine{Now: time.Now}
	if _, _, err := e.delegate(&r, r.Members[0], "only-work-created", `{"role":"developer","text":"Implement.","work_key":"implementation"}`); err != nil {
		t.Fatal(err)
	}
	if len(r.Members) != 2 {
		t.Fatal("roles or required work automatically scheduled assignments")
	}
	developer := r.Members[1]
	if _, _, err := e.delegate(&r, developer, "tester-early", `{"role":"tester","text":"Test."}`); err == nil {
		t.Fatal("tester assignment accepted without saved prerequisite evidence")
	}
	r.Results = []ResultRef{{ID: "developer-result", MemberID: developer.ID, Role: developer.Role, Outcome: "success"}}
	r.Members[1].Outcome, r.Members[1].ResultID = "success", "developer-result"
	if _, _, err := e.delegate(&r, developer, "tester", `{"role":"tester","text":"Test.","dependencies":["developer-result"]}`); err != nil {
		t.Fatal(err)
	}
	tester := r.Members[2]
	if tester.Depth != 2 || tester.Workflow.ContractVersion != task.DeadlineContract || tester.WorkKey != "" {
		t.Fatal("dependency role did not retain correct assignment and contract")
	}
	if err := checkCompletion(r, map[string]bool{"developer-result": true}, ""); err == nil {
		t.Fatal("completion was accepted without required final review")
	}
	r.Results = append(r.Results, ResultRef{ID: "tester-result", MemberID: tester.ID, Role: tester.Role, Outcome: "success"})
	r.Members[2].Outcome, r.Members[2].ResultID = "success", "tester-result"
	if _, _, err := e.delegate(&r, r.Members[0], "reviewer", `{"role":"reviewer","text":"Review.","dependencies":["tester-result"],"work_key":"final-review"}`); err != nil {
		t.Fatal(err)
	}
	r.Members[3].Outcome, r.Members[3].ResultID = "success", "reviewer-result"
	if err := checkCompletion(r, map[string]bool{"developer-result": true, "reviewer-result": true}, ""); err != nil || len(r.Members) != 4 {
		t.Fatalf("completion with unassigned optional role failed: members=%d error=%v", len(r.Members), err)
	}
}

func TestDeadlineContractActionsDoNotHoldLargeGraphAndStatusHasMorePages(t *testing.T) {
	t.Parallel()
	r := causalRecord()
	r.Workflow.ContractVersion = task.DeadlineContract
	r.Deadline = time.Now().Add(time.Hour)
	text := strings.Repeat("a", 1<<20)
	for i := range 17 {
		r.Actions = append(r.Actions, Action{ID: memberID("task", string(rune('a'+i))), Reply: task.ToolReply{Content: text}})
	}
	for range 130 {
		r.Results = append(r.Results, ResultRef{ID: "result"})
	}
	store := &fixtureWorkflowStore{}
	e := Engine{
		Now: time.Now, store: store, executions: fixtureExecutionStore{
			records: map[string]task.Record{"lead": {RuntimeConnected: true}},
		},
		runtime: fixtureRuntime{calls: map[string][]task.ToolCall{"lead-session": {{ID: "status-page", Name: "workflow_status", Arguments: `{"offset":64}`}}}},
	}
	if err := e.callsFor(t.Context(), &r, "lead"); err != nil || r.AdmissionHeld || len(r.Actions) != 18 {
		t.Fatalf("task-timeout graph at legacy byte/receipt limit did not accept status: held=%v actions=%d error=%v", r.AdmissionHeld, len(r.Actions), err)
	}
	var page struct {
		Results    []ResultRef `json:"results"`
		NextOffset int         `json:"next_offset"`
	}
	last := store.saved.Actions[len(store.saved.Actions)-1]
	if err := json.Unmarshal([]byte(last.Reply.Content), &page); err != nil || last.Reply.IsError || len(page.Results) != 64 || page.NextOffset != 128 {
		t.Fatalf("unexpected status page: result count=%d next=%d error=%v", len(page.Results), page.NextOffset, err)
	}
}

func TestDelegationFreezesExplicitRepositorySelection(t *testing.T) {
	tests := []struct {
		name      string
		selection string
		mode      string
		accepted  bool
		selected  bool
	}{
		{name: "omitted"},
		{name: "unknown alias", selection: `,"repositories":["other"]`},
		{name: "duplicate alias", selection: `,"repositories":["app","app"]`},
		{name: "hosted checkout", selection: `,"repositories":["app"]`, mode: task.Hosted},
		{name: "hosted without checkout", selection: `,"repositories":[]`, mode: task.Hosted, accepted: true},
		{name: "selected repo only", selection: `,"repositories":["app"]`, mode: task.SelfHosted, accepted: true, selected: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			r := Record{
				ID: "team", ExecutionBackend: "temporal",
				Workflow: task.Workflow{Roles: []task.Role{{Name: "developer"}}},
				Repositories: map[string]task.RepositorySnapshot{
					"app":  {URL: "app-url", Revision: "app-commit", RequestedRef: "refs/heads/main", Access: task.RepositoryWrite},
					"docs": {URL: "docs-url", Revision: "docs-commit", Access: task.RepositoryRead},
				},
				FrozenBindings: map[string]task.Binding{"developer": {Mode: test.mode}},
			}
			engine := &Engine{Now: time.Now}
			arguments := `{"role":"developer","text":"Repair the app"` + test.selection + "}"
			_, _, err := engine.delegate(&r, Member{ID: "lead", Role: "coordinator"}, "action", arguments)
			if (err == nil) != test.accepted {
				t.Fatalf("acceptance = %v, want %t", err, test.accepted)
			}
			if !test.accepted {
				if len(r.Members) != 0 {
					t.Fatal("invalid delegation created an assignment")
				}
				return
			}
			assignment := r.Members[0]
			checkout, selected := assignment.Workflow.Repositories["app"]
			if selected != test.selected {
				t.Fatalf("unexpected checkout plan: %+v", assignment.Workflow.Repositories)
			}
			if selected && (len(assignment.Workflow.Repositories) != 1 || checkout.BaseCommit != "app-commit" ||
				checkout.BaseRef != "refs/heads/main" || checkout.Branch != "tasks/team/"+assignment.ID) {
				t.Fatalf("checkout was not frozen to the assigned repository and stable branch: %+v", checkout)
			}
		})
	}
}
