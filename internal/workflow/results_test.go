package workflow

import (
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

func TestResultRequiresCausalResponseToPendingQuestion(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		replies   []string
		confirmed bool
		accepted  bool
	}{
		{name: "old result omitted response", confirmed: true},
		{name: "wrong delivery identity", replies: []string{"wrong"}, confirmed: true},
		{name: "unconfirmed delivery", replies: []string{"question"}},
		{name: "confirmed inbound delivery", replies: []string{"question"}, confirmed: true, accepted: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			r := causalRecord()
			r.Members[1].AwaitingResponse = true
			r.Deliveries = []Delivery{inboundQuestion(tt.confirmed)}
			e := Engine{Now: time.Now}
			_, result, err := e.result(&r, r.Members[1], "new-worker-action", parsedResult(t, "analyst", tt.replies, nil))
			if (err == nil) != tt.accepted {
				t.Fatalf("result error = %v, want acceptance %t", err, tt.accepted)
			}
			if !tt.accepted {
				if result != nil || r.Members[1].ResultID != "analysis-old" || r.Deliveries[0].Responded {
					t.Fatal("rejected result changed existing evidence")
				}
				return
			}
			if result == nil || r.Members[1].ResultID != result.ID || !r.Deliveries[0].Responded ||
				r.Members[1].AwaitingResponse || r.WorkRevision <= 1 {
				t.Fatal("accepted result did not record a revised answer and causal response")
			}
		})
	}
}

func TestCoordinatorCannotFinishWithStaleRequiredWork(t *testing.T) {
	t.Parallel()
	r := causalRecord()
	r.Members[1].ResultID = "analysis-new"
	r.Results = append(r.Results, ResultRef{ID: "analysis-new", MemberID: "worker", Role: "analyst", Outcome: "success"})
	r.WorkRevision++
	e := Engine{Now: time.Now}

	_, result, err := e.result(&r, r.Members[0], "stale-final", parsedResult(t, "coordinator", nil, []string{"analysis-old"}))
	if err == nil || result != nil || r.LatestResultID != "final-old" || r.CompletedRevision == r.WorkRevision {
		t.Fatal("coordinator claimed completion against a prior revision of required work")
	}
	_, result, err = e.result(&r, r.Members[0], "current-final", parsedResult(t, "coordinator", nil, []string{"analysis-new"}))
	if err != nil {
		t.Fatalf("coordinator could not finish with current evidence: %v", err)
	}
	if result == nil || r.LatestResultID != result.ID || r.CompletedRevision != r.WorkRevision {
		t.Fatal("coordinator did not persist the current completion revision")
	}
}

func TestResultRevisionRespectsRoleClosePolicy(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name  string
		close bool
	}{
		{name: "kept open"},
		{name: "terminal role", close: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			r := causalRecord()
			r.Members[1].Workflow.CloseAfterResult = tt.close
			e := Engine{Now: time.Now}
			_, result, err := e.result(&r, r.Members[1], "revised-worker-action", parsedResult(t, "analyst", nil, nil))
			if tt.close {
				if err == nil || result != nil || r.Members[1].ResultID != "analysis-old" {
					t.Fatal("terminal assignment accepted a second result")
				}
				return
			}
			if err != nil || result == nil || r.Members[1].ResultID != result.ID || r.Results[1].ID != "analysis-old" ||
				r.WorkRevision <= 1 {
				t.Fatalf("kept-open assignment did not retain evidence and accept a revision: %v", err)
			}
		})
	}
}

func causalRecord() Record {
	return Record{
		ID: "team", Namespace: "research", ExecutionBackend: "temporal", State: "completed", Deadline: time.Now().Add(time.Hour),
		WorkRevision: 1, CompletedRevision: 1, LatestResultID: "final-old",
		Results: []ResultRef{
			{ID: "final-old", MemberID: "lead", Role: "coordinator", Outcome: "success"},
			{ID: "analysis-old", MemberID: "worker", Role: "analyst", WorkKey: "north", Outcome: "success"},
		},
		Workflow: task.Workflow{
			RequiredWork: []task.WorkItem{{Key: "north", Role: "analyst"}},
		},
		Members: []Member{
			{
				ID: "lead", Attempt: 1, ExecutionID: executionID("lead", 1), Role: "coordinator", SessionID: "lead-session",
				ResultID: "final-old", State: task.Running, Outcome: "success",
				Workflow: task.Workflow{OutputKinds: map[string]string{"output": "text"}},
			},
			{
				ID: "worker", Attempt: 1, ExecutionID: executionID("worker", 1), ParentMemberID: "lead", Role: "analyst", WorkKey: "north", SessionID: "worker-session",
				ResultID: "analysis-old", State: task.Running, Outcome: "success",
				Workflow: task.Workflow{OutputKinds: map[string]string{"output": "text"}},
			},
		},
	}
}

func successfulResult(completeTask bool, respondingTo, references []string) string {
	fields := map[string]any{
		"complete_task": completeTask, "outcome": "success", "outputs": []map[string]string{{"name": "output", "kind": "text", "content": "Answer."}},
	}
	if len(references) != 0 {
		fields["references"] = references
	}
	if len(respondingTo) != 0 {
		fields["responding_to"] = respondingTo
	}
	return encode(fields)
}

func parsedResult(t *testing.T, role string, respondingTo, references []string) resultInput {
	t.Helper()
	var input resultInput
	if err := decode(successfulResult(role == "coordinator", respondingTo, references), &input); err != nil {
		t.Fatal(err)
	}
	return input
}

func TestResultPreservesReportedCommitsAndTestProvenance(t *testing.T) {
	r := causalRecord()
	e := Engine{Now: time.Now}
	input := parsedResult(t, "analyst", nil, nil)
	input.Repositories = map[string]task.RepositoryCommit{
		"app": {Commit: strings.Repeat("a", 40), Ref: "refs/heads/tasks/team/worker"},
	}
	input.TestReport = "go test ./... passed"
	_, result, err := e.result(&r, r.Members[1], "action", input)
	if err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(result.Repositories, input.Repositories) || result.TestReport != input.TestReport || result.TestReportSource != "agent_reported" {
		t.Fatalf("incorrect saved result: %+v", result)
	}
}

func TestCoordinatorCanSaveDraftForReviewBeforeCompletingTask(t *testing.T) {
	r := causalRecord()
	r.State, r.LatestResultID, r.Members[0].ResultID, r.Members[0].Outcome = "running", "", "", ""
	// Required work may still be outstanding when the coordinator posts a draft.
	r.Members[1].Outcome = ""
	e := Engine{Now: time.Now}
	complete := false
	input := resultInput{CompleteTask: &complete, Outcome: "success", Repositories: map[string]task.RepositoryCommit{
		"app": {Commit: strings.Repeat("a", 40), Ref: "refs/heads/tasks/team/lead"},
	}}
	_, draft, err := e.result(&r, r.Members[0], "draft", input)
	if err != nil {
		t.Fatal(err)
	}
	if r.LatestResultID != "" || r.State == "completed" || r.Members[0].ResultID != "" || r.Results[len(r.Results)-1].ID != draft.ID {
		t.Fatal("coordinator draft completed the task or was not saved")
	}
	complete = true
	if _, _, err := e.result(&r, r.Members[1], "worker-final", input); err == nil {
		t.Fatal("worker could request task completion")
	}
	if _, _, err := e.result(&r, r.Members[0], "incomplete-final", input); err == nil {
		t.Fatal("final result bypassed completion checks")
	}
}

func TestAcceptedFinalResultFreezesEvidenceDuringAcknowledgement(t *testing.T) {
	r := causalRecord()
	e := Engine{Now: time.Now, Tools: &preparationTools{}}
	for _, name := range []string{"workflow_result", "workflow_review", "workflow_delegate", "workflow_plan", "workflow_question"} {
		if _, _, err := e.effect(t.Context(), &r, r.Members[0], "later-action", task.ToolCall{Name: name, Arguments: `{}`}); err == nil {
			t.Fatalf("task accepted %s after its final result", name)
		}
	}
	if _, _, err := e.effect(t.Context(), &r, r.Members[0], "read", task.ToolCall{Name: "workflow_status", Arguments: `{}`}); err != nil {
		t.Fatal(err)
	}
}
