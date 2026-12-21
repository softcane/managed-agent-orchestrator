package temporalexec

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	graph "github.com/softcane/managed-agent-orchestrator/internal/workflow"
)

type commandMemory struct{ record durable.Task }

func (s *commandMemory) Get(context.Context, string, string) (durable.Task, error) {
	raw, _ := json.Marshal(s.record)
	var clone durable.Task
	_ = json.Unmarshal(raw, &clone)
	return clone, nil
}
func (s *commandMemory) Save(_ context.Context, r durable.Task, revision int64) (durable.Task, error) {
	if revision != s.record.Revision {
		return durable.Task{}, task.ErrConflict
	}
	r.Revision++
	s.record = r
	return r, nil
}

type graphFixture struct {
	record                   graph.Record
	advances                 int
	answers                  int
	answerErr                error
	stops                    int
	cleanupCalls             int
	replacementContinuations []string
	replacementMembers       []string
	replacementErrors        map[string]error
}

func (g *graphFixture) Snapshot(context.Context, string, string) (graph.Record, error) {
	return g.record, nil
}
func (g *graphFixture) AdvanceMember(context.Context, string, string, string, string) error {
	g.advances++
	return nil
}
func (g *graphFixture) ProcessTools(context.Context, string, string, string, string) error {
	return nil
}
func (g *graphFixture) Reply(context.Context, string, string) error                      { return nil }
func (g *graphFixture) Deliver(context.Context, string, string) error                    { return nil }
func (g *graphFixture) WaitMember(context.Context, string, string, string, string) error { return nil }
func (g *graphFixture) SuspendUnstarted(_ context.Context, _, _, id, executionID string) (bool, error) {
	for i := range g.record.Members {
		m := &g.record.Members[i]
		if m.ID != id {
			continue
		}
		if m.ExecutionID != executionID {
			return false, task.ErrConflict
		}
		if m.State == task.Accepted && !m.Materialized && m.SessionID == "" && !m.StopRequested {
			m.UnstartedSuspended = true
			return true, nil
		}
		return false, nil
	}
	return false, task.ErrNotFound
}
func (g *graphFixture) ClearUnstartedSuspensions(context.Context, string, string) error {
	for i := range g.record.Members {
		g.record.Members[i].UnstartedSuspended = false
	}
	return nil
}

func (g *graphFixture) PurgeRetainedMember(_ context.Context, _, _, memberID, executionID string) error {
	for i := range g.record.Members {
		m := &g.record.Members[i]
		if m.ID != memberID {
			continue
		}
		if m.ExecutionID == executionID {
			m.State = task.Closed
			m.StopRequested = true
			m.ResourcesRetained = false
			return nil
		}
		for j := range m.PriorExecutions {
			prior := &m.PriorExecutions[j]
			if prior.ID == executionID {
				prior.ResourcesRetained = false
				return nil
			}
		}
	}
	return task.ErrNotFound
}

func (g *graphFixture) CleanupMember(context.Context, string, string, string, string) error {
	g.cleanupCalls++
	g.record.Members[0].StopRequested = true
	return nil
}
func (g *graphFixture) ReplaceMember(_ context.Context, _, _, memberID, _, continuation string) error {
	g.replacementContinuations = append(g.replacementContinuations, continuation)
	g.replacementMembers = append(g.replacementMembers, memberID)
	return g.replacementErrors[memberID]
}
func (g *graphFixture) RequestStop(context.Context, string, string) error {
	g.stops++
	g.record.StopRequested = true
	return nil
}
func (g *graphFixture) RequestExpiry(context.Context, string, string) error {
	g.record.StopRequested = true
	g.record.Reason = "deadline_reached"
	return nil
}
func (g *graphFixture) Finalize(context.Context, string, string) error { return nil }
func (g *graphFixture) Answer(context.Context, string, string, string, string, string, string) error {
	g.answers++
	return g.answerErr
}

func newActivitiesFixture(t *testing.T) (*Activities, *commandMemory, *graphFixture) {
	t.Helper()
	s := &commandMemory{record: durable.Task{ID: "task", Namespace: "ns", DesiredState: durable.Running, State: durable.Running, ContractVersion: task.DeadlineContract, Deadline: time.Now().Add(time.Hour)}}
	d, err := durable.NewService(s)
	if err != nil {
		t.Fatal(err)
	}
	g := &graphFixture{record: graph.Record{ID: "task", Namespace: "ns", ExecutionBackend: durable.Backend, Members: []graph.Member{{ID: "member", Role: "coordinator", ExecutionID: "attempt", Attempt: 1, State: task.Running}}}}
	return &Activities{Graph: g, Commands: d}, s, g
}

func TestActivitiesSavedPauseRevokesNewMutations(t *testing.T) {
	a, s, g := newActivitiesFixture(t)
	d := a.Commands.(*durable.Service)
	if _, _, err := d.Command(t.Context(), "ns", "task", "caller", "pause", durable.CommandInput{Kind: "pause"}); err != nil {
		t.Fatal(err)
	}
	input := TaskInput{Namespace: "ns", TaskID: "task"}
	control, err := a.Control(t.Context(), input)
	if err != nil {
		t.Fatal(err)
	}
	if !control.Paused || s.record.Commands[0].State != durable.Saved {
		t.Fatal("pause incorrectly applied before cleanup")
	}
	if a.Advance(t.Context(), MemberInput{Task: input, MemberID: "member", ExecutionID: "attempt"}) == nil || g.advances != 0 {
		t.Fatal("saved pause allowed provider mutation")
	}
	g.record.Members[0].State = task.Closed
	if _, err := a.Control(t.Context(), input); err != nil {
		t.Fatal(err)
	}
	if s.record.Commands[0].State != durable.Applied || s.record.State != durable.Paused {
		t.Fatal("pause not acknowledged after cleanup")
	}
}

func TestActivitiesDeliveredCommandStillApplies(t *testing.T) {
	a, s, g := newActivitiesFixture(t)
	d := a.Commands.(*durable.Service)
	_, _, err := d.Command(t.Context(), "ns", "task", "caller", "cancel", durable.CommandInput{Kind: "cancel"})
	if err != nil {
		t.Fatal(err)
	}
	// Preserve recovery coverage for an already-delivered command from saved state.
	deliveredAt := time.Now().UTC()
	s.record.Commands[0].State = durable.Delivered
	s.record.Commands[0].DeliveredAt = &deliveredAt
	g.record.Members[0].State = task.Closed
	control, err := a.Control(t.Context(), TaskInput{Namespace: "ns", TaskID: "task"})
	if err != nil {
		t.Fatal(err)
	}
	if !control.Cancelled || s.record.Commands[0].State != durable.Applied || g.stops != 1 {
		t.Fatal("delivered command was lost")
	}
}

func TestActivitiesCancellationWaitsForUnknownSessionIdentity(t *testing.T) {
	a, store, g := newActivitiesFixture(t)
	g.record.Deadline = store.record.Deadline
	m := &g.record.Members[0]
	m.State, m.Reason, m.StopRequested = task.Held, "cleanup_session_identity_unknown", true
	d := a.Commands.(*durable.Service)
	if _, _, err := d.Command(t.Context(), "ns", "task", "caller", "cancel", durable.CommandInput{Kind: "cancel"}); err != nil {
		t.Fatal(err)
	}
	input := TaskInput{Namespace: "ns", TaskID: "task"}
	control, err := a.Control(t.Context(), input)
	if err != nil || !control.Cancelled || store.record.State != "blocked" || store.record.Commands[0].State != durable.Saved {
		t.Fatalf("cancellation while identity unknown: control=%+v state=%s command=%s err=%v", control, store.record.State, store.record.Commands[0].State, err)
	}
	snapshot, err := a.Snapshot(t.Context(), input)
	if err != nil || !snapshot.WaitingForCleanupIdentity || snapshot.Closed || len(snapshot.Members) != 1 || !snapshot.Members[0].Cleanup {
		t.Fatalf("identity hold must remain reconcilable: %+v, %v", snapshot, err)
	}
	g.record.Members = append(g.record.Members, graph.Member{ID: "other", ExecutionID: "other-attempt", State: task.Running})
	snapshot, err = a.Snapshot(t.Context(), input)
	if err != nil || snapshot.WaitingForCleanupIdentity || len(snapshot.Members) != 2 {
		t.Fatalf("held identity slowed independent cleanup: %+v, %v", snapshot, err)
	}
	for i := range g.record.Members {
		g.record.Members[i].State = task.Closed
	}
	if _, err := a.Control(t.Context(), input); err != nil || store.record.State != durable.Cancelled || store.record.Commands[0].State != durable.Applied {
		t.Fatalf("resolved cancellation: state=%s command=%s err=%v", store.record.State, store.record.Commands[0].State, err)
	}
}

func TestRejectedSessionCreationParksUntilCommandOrDeadline(t *testing.T) {
	a, store, g := newActivitiesFixture(t)
	g.record.Deadline = store.record.Deadline
	m := &g.record.Members[0]
	m.State, m.Reason, m.Materialized = task.Held, "session_create_rejected", true
	m.CreateFailure = &task.SessionCreateFailure{Stage: "dispatch", HTTPStatus: 400, Category: "invalid_request", DefinitelyNotCreated: true}
	input := TaskInput{Namespace: "ns", TaskID: "task"}
	snapshot, err := a.Snapshot(t.Context(), input)
	if err != nil || len(snapshot.Members) != 0 || !snapshot.WaitForCommand || snapshot.Closed {
		t.Fatalf("definitive rejection should park: %+v, %v", snapshot, err)
	}
	// An unknown dispatch outcome remains eligible for identity observation.
	m.CreateFailure.DefinitelyNotCreated = false
	snapshot, err = a.Snapshot(t.Context(), input)
	if err != nil || len(snapshot.Members) != 1 || snapshot.WaitForCommand {
		t.Fatalf("ambiguous outcome must remain observable: %+v, %v", snapshot, err)
	}
	m.CreateFailure.DefinitelyNotCreated = true
	g.record.StopRequested = true
	snapshot, err = a.Snapshot(t.Context(), input)
	if err != nil || len(snapshot.Members) != 1 || snapshot.WaitForCommand || snapshot.Closed {
		t.Fatalf("cancel must reconcile the rejected create: %+v, %v", snapshot, err)
	}
}

func TestActivitiesQuestionBlocksAffectedWorkOnly(t *testing.T) {
	a, s, g := newActivitiesFixture(t)
	s.record.Questions = []durable.Question{{ID: "question", MemberID: "member", WorkItemIDs: []string{"member"}}}
	g.record.Members = append(g.record.Members, graph.Member{ID: "independent", ExecutionID: "independent-attempt", State: task.Running})
	snapshot, err := a.Snapshot(t.Context(), TaskInput{Namespace: "ns", TaskID: "task"})
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Members) != 2 || !snapshot.Members[0].Cleanup || snapshot.Members[1].Cleanup {
		t.Fatalf("wrong eligible work: %+v", snapshot.Members)
	}
	s.record.Questions[0].WorkItemIDs = nil
	snapshot, err = a.Snapshot(t.Context(), TaskInput{Namespace: "ns", TaskID: "task"})
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Members) != 2 || !snapshot.Members[0].Cleanup || !snapshot.Members[1].Cleanup {
		t.Fatal("task-wide question admitted work")
	}
}

func TestActivitiesStaleAttemptCannotAdvanceReplacement(t *testing.T) {
	a, _, g := newActivitiesFixture(t)
	err := a.Advance(t.Context(), MemberInput{Task: TaskInput{Namespace: "ns", TaskID: "task"}, MemberID: "member", ExecutionID: "stale"})
	if err == nil || g.advances != 0 {
		t.Fatal("stale child advanced replacement")
	}
}

func TestActivitiesAnswerCannotBlockCancellation(t *testing.T) {
	a, s, g := newActivitiesFixture(t)
	s.record.Questions = []durable.Question{{ID: "question", MemberID: "member"}}
	d := a.Commands.(*durable.Service)
	if _, _, err := d.Command(t.Context(), "ns", "task", "caller", "answer", durable.CommandInput{Kind: "answer", QuestionID: "question", Text: "answer"}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := d.Command(t.Context(), "ns", "task", "caller", "cancel", durable.CommandInput{Kind: "cancel"}); err != nil {
		t.Fatal(err)
	}
	g.answerErr = task.ErrConflict
	g.record.Members[0].State = task.Closed
	control, err := a.Control(t.Context(), TaskInput{Namespace: "ns", TaskID: "task"})
	if err != nil {
		t.Fatal(err)
	}
	if !control.Cancelled || s.record.Commands[0].State != durable.Rejected || s.record.Commands[1].State != durable.Applied || g.answers != 0 {
		t.Fatal("earlier undeliverable answer blocked cancellation")
	}
}

func TestSafeErrorDoesNotExposeUnderlyingError(t *testing.T) {
	err := safeError(errors.New("sensitive-provider-response"))
	if err == nil || strings.Contains(err.Error(), "sensitive") {
		t.Fatal("raw provider error exposed")
	}
}

func TestCompletionWaitsForFinalReplyAndIgnoresSupersededDelivery(t *testing.T) {
	r := graph.Record{LatestResultID: "final", WorkRevision: 2, CompletedRevision: 2, Actions: []graph.Action{{ID: "reply"}}, Deliveries: []graph.Delivery{{ID: "old", SupersededBy: "replacement"}}}
	if completionReady(r) {
		t.Fatal("final reply unconfirmed")
	}
	r.Actions[0].ReplyConfirmed = true
	if !completionReady(r) {
		t.Fatal("superseded delivery blocks completion")
	}
}

func TestCompletionRequiresVerifiedRecipientReadForUnknownNativeDelivery(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*graph.Record)
		want   bool
	}{
		{name: "confirmed recipient read", want: true},
		{name: "read attempted without confirmation", change: func(r *graph.Record) { r.Actions[0].ReplyConfirmed = false }},
		{name: "wrong recipient", change: func(r *graph.Record) { r.Actions[0].MemberID = "other" }},
		{name: "retired read", change: func(r *graph.Record) { r.Actions[0].Retired = true }},
		{name: "conflicting read evidence", change: func(r *graph.Record) { r.Actions[0].Held = true }},
		{name: "stale recipient execution", change: func(r *graph.Record) { r.Actions[0].ExecutionID = "previous-execution" }},
		{name: "failed read", change: func(r *graph.Record) { r.Actions[0].Reply.IsError = true }},
		{name: "different message", change: func(r *graph.Record) { r.Actions[0].Reply.Call.Arguments = `{"message_id":"other-message"}` }},
		{name: "different returned content", change: func(r *graph.Record) {
			r.Actions[0].Reply.Content = strings.ReplaceAll(r.Actions[0].Reply.Content, "Original saved message bytes.", "Different message bytes.")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			delivery := graph.Delivery{ID: "message", SenderID: "sender", RecipientID: "recipient", RecipientExecutionID: "current-execution", Message: task.Message{ID: "message", Text: "Original saved message bytes."}, Attempted: true, Held: true, Reason: "message_outcome_unknown"}
			content, err := json.Marshal(struct {
				MessageID        string `json:"message_id"`
				SenderID         string `json:"sender_id"`
				RecipientID      string `json:"recipient_id"`
				Text             string `json:"text"`
				RequiresResponse bool   `json:"requires_response"`
				SupersededBy     string `json:"superseded_by"`
			}{MessageID: delivery.ID, SenderID: delivery.SenderID, RecipientID: delivery.RecipientID, Text: delivery.Message.Text})
			if err != nil {
				t.Fatal(err)
			}
			r := graph.Record{
				LatestResultID: "final", WorkRevision: 2, CompletedRevision: 2,
				Members:    []graph.Member{{ID: "recipient", ExecutionID: "current-execution"}},
				Deliveries: []graph.Delivery{delivery},
				Actions:    []graph.Action{{ID: "read", MemberID: "recipient", ExecutionID: "current-execution", ReplyAttempted: true, ReplyConfirmed: true, Reply: task.ToolReply{Call: task.ToolCall{ID: "read-call", Name: "workflow_read_message", Arguments: `{"message_id":"message"}`}, Content: string(content)}}},
			}
			if tc.change != nil {
				tc.change(&r)
			}
			if got := completionReady(r); got != tc.want {
				t.Fatalf("completion ready=%v, want %v", got, tc.want)
			}
			if r.Deliveries[0].Confirmed || !r.Deliveries[0].Held || r.Deliveries[0].Reason != delivery.Reason {
				t.Fatal("alternate receipt rewrote native transport evidence")
			}
		})
	}
}

func TestActivitiesDuplicateAnswersHaveOneDelivery(t *testing.T) {
	a, s, g := newActivitiesFixture(t)
	s.record.Questions = []durable.Question{{ID: "question", MemberID: "member"}}
	d := a.Commands.(*durable.Service)
	for _, id := range []string{"first", "second"} {
		if _, _, err := d.Command(t.Context(), "ns", "task", "caller", id, durable.CommandInput{Kind: "answer", QuestionID: "question", Text: id}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := a.Control(t.Context(), TaskInput{Namespace: "ns", TaskID: "task"}); err != nil {
		t.Fatal(err)
	}
	if g.answers != 1 || s.record.Commands[0].State != durable.Applied || s.record.Commands[1].State != durable.Rejected {
		t.Fatal("superseded answer delivered")
	}
}

func TestActivitiesPauseWithoutRepositoryVerificationDoesNotStopCompute(t *testing.T) {
	a, s, g := newActivitiesFixture(t)
	s.record.DesiredState = durable.Paused
	g.record.Members[0].Materialized = true
	g.record.Members[0].Workflow.Binding.Mode = task.SelfHosted
	g.record.Members[0].Workflow.Repositories = map[string]task.RepositoryCheckout{"app": {BaseCommit: "baseline"}}
	err := a.Cleanup(t.Context(), MemberInput{Task: TaskInput{Namespace: "ns", TaskID: "task"}, MemberID: "member", ExecutionID: "attempt"})
	if err == nil {
		t.Fatal("pause without Git verification stopped compute")
	}
}

func TestPendingGitPauseCanBeSupersededWithoutDestroyingWorkspace(t *testing.T) {
	for _, newer := range []string{"resume", "cancel"} {
		t.Run(newer, func(t *testing.T) {
			a, s, g := newActivitiesFixture(t)
			d := a.Commands.(*durable.Service)
			g.record.Members[0].Materialized = true
			g.record.Members[0].Workflow.Binding.Mode = task.SelfHosted
			g.record.Members[0].Workflow.Repositories = map[string]task.RepositoryCheckout{"app": {BaseCommit: "baseline"}}
			a.Preparation = blockedGitPause{}
			taskInput := TaskInput{Namespace: "ns", TaskID: "task"}
			memberInput := MemberInput{Task: taskInput, MemberID: "member", ExecutionID: "attempt", Cleanup: true}
			pause, _, err := d.Command(t.Context(), taskInput.Namespace, taskInput.TaskID, "caller", "pause", durable.CommandInput{Kind: "pause"})
			if err != nil {
				t.Fatal(err)
			}
			if err := a.Cleanup(t.Context(), memberInput); err == nil || g.cleanupCalls != 0 {
				t.Fatalf("dirty pause destroyed compute: %v", err)
			}
			if _, _, err := d.Command(t.Context(), taskInput.Namespace, taskInput.TaskID, "caller", newer, durable.CommandInput{Kind: newer}); err != nil {
				t.Fatal(err)
			}
			control, err := a.Control(t.Context(), taskInput)
			if err != nil || s.record.Commands[0].State != durable.Rejected || s.record.Commands[0].Reason != "pause_superseded" || s.record.Commands[0].Receipt != pause {
				t.Fatalf("pending pause did not settle with its original receipt: %+v, %v", s.record.Commands[0], err)
			}
			if newer == "resume" {
				if control.Paused || s.record.Commands[1].State != durable.Applied {
					t.Fatalf("resume did not restore running authority: %+v", control)
				}
				if err := a.Cleanup(t.Context(), memberInput); err != nil || g.cleanupCalls != 0 {
					t.Fatalf("stale pause cleanup destroyed resumed compute: %v", err)
				}
				return
			}
			if !control.Cancelled {
				t.Fatal("cancellation did not supersede dirty pause")
			}
			if err := a.Cleanup(t.Context(), memberInput); err != nil || g.cleanupCalls != 1 {
				t.Fatalf("cancellation could not clean up compute: %v", err)
			}
			g.record.Members[0].State = task.Closed
			if _, err := a.Control(t.Context(), taskInput); err != nil || s.record.Commands[1].State != durable.Applied {
				t.Fatalf("cancel did not settle: %v", err)
			}
		})
	}
}

type blockedGitPause struct{}

func (blockedGitPause) PrepareCleanup(context.Context, string, string, string, string) error {
	return task.ErrConflict
}

type preparationFixture struct{ calls int }

func (p *preparationFixture) PrepareCleanup(context.Context, string, string, string, string) error {
	p.calls++
	if p.calls > 1 {
		return task.ErrUnknown
	}
	return nil
}

func TestActivitiesOrdinaryCleanupDoesNotReadWorkspace(t *testing.T) {
	a, s, g := newActivitiesFixture(t)
	s.record.DesiredState = durable.Paused
	g.record.Members[0].Materialized = true
	g.record.Members[0].Workflow.Binding.Mode = task.SelfHosted
	preparation := &preparationFixture{}
	a.Preparation = preparation
	input := MemberInput{Task: TaskInput{Namespace: "ns", TaskID: "task"}, MemberID: "member", ExecutionID: "attempt"}
	if err := a.Cleanup(t.Context(), input); err != nil {
		t.Fatal(err)
	}
	// Graph cleanup has persisted StopRequested and may already have removed
	// compute. Its retry must reconcile closure, not try to capture it again.
	if err := a.Cleanup(t.Context(), input); err != nil {
		t.Fatal(err)
	}
	if preparation.calls != 0 || g.cleanupCalls != 2 {
		t.Fatalf("captures=%d cleanups=%d", preparation.calls, g.cleanupCalls)
	}
}

func TestActivitiesAnswerCapacityRejectsCommandWithoutAnsweringQuestion(t *testing.T) {
	a, s, g := newActivitiesFixture(t)
	s.record.Questions = []durable.Question{{ID: "question", MemberID: "member"}}
	d := a.Commands.(*durable.Service)
	if _, _, err := d.Command(t.Context(), "ns", "task", "caller", "answer", durable.CommandInput{Kind: "answer", QuestionID: "question", Text: "decision"}); err != nil {
		t.Fatal(err)
	}
	g.answerErr = task.ErrCapacity
	if _, err := a.Control(t.Context(), TaskInput{Namespace: "ns", TaskID: "task"}); err != nil {
		t.Fatal(err)
	}
	if s.record.Commands[0].State != durable.Rejected || s.record.Questions[0].CommandID != "" {
		t.Fatal("capacity rejection lost command or answered question")
	}
}

func TestActivitiesPauseBeforeFirstAdvanceKeepsOriginalGeneration(t *testing.T) {
	a, s, g := newActivitiesFixture(t)
	g.record.Members[0].State = task.Accepted
	d := a.Commands.(*durable.Service)
	input := TaskInput{Namespace: "ns", TaskID: "task"}
	member := MemberInput{Task: input, MemberID: "member", ExecutionID: "attempt"}
	if _, _, err := d.Command(t.Context(), "ns", "task", "caller", "pause", durable.CommandInput{Kind: "pause"}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Control(t.Context(), input); err != nil {
		t.Fatal(err)
	}
	if s.record.Commands[0].State == durable.Applied {
		t.Fatal("pause applied before locked quiescence check")
	}
	if err := a.Cleanup(t.Context(), member); err != nil {
		t.Fatal(err)
	}
	if g.cleanupCalls != 0 || g.record.Members[0].State != task.Accepted || !g.record.Members[0].UnstartedSuspended {
		t.Fatal("never-started assignment was closed")
	}
	if _, err := a.Control(t.Context(), input); err != nil {
		t.Fatal(err)
	}
	if s.record.Commands[0].State != durable.Applied {
		t.Fatal("quiescent pause not applied")
	}
	snapshot, err := a.Snapshot(t.Context(), input)
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Members) != 0 {
		t.Fatal("parked task scheduled children")
	}
	if _, _, err := d.Command(t.Context(), "ns", "task", "caller", "resume", durable.CommandInput{Kind: "resume"}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Control(t.Context(), input); err != nil {
		t.Fatal(err)
	}
	if g.record.Members[0].UnstartedSuspended {
		t.Fatal("resume retained stale suspension acknowledgement")
	}
	if err := a.Advance(t.Context(), member); err != nil {
		t.Fatal(err)
	}
	if g.advances != 1 || len(s.record.WorkItems) != 1 || s.record.WorkItems[0].ActiveAttempt != 1 || s.record.WorkItems[0].Attempts[0].ExecutionID != "attempt" {
		t.Fatal("resume burned an unregistered generation")
	}
}

func TestActivitiesCancelIncludesParkedQuestionBlockedMember(t *testing.T) {
	a, s, g := newActivitiesFixture(t)
	g.record.Members[0].State = task.Accepted
	g.record.Members[0].UnstartedSuspended = true
	s.record.DesiredState = durable.Cancelled
	s.record.Questions = []durable.Question{{ID: "question", WorkItemIDs: []string{"member"}}}
	snapshot, err := a.Snapshot(t.Context(), TaskInput{Namespace: "ns", TaskID: "task"})
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Members) != 1 || !snapshot.Members[0].Cleanup {
		t.Fatal("cancellation omitted parked member cleanup")
	}
}

func TestActivitiesRecoveryReferencesNormalGitAndSavedResults(t *testing.T) {
	a, s, g := newActivitiesFixture(t)
	m := &g.record.Members[0]
	if err := a.Commands.RegisterWork(t.Context(), "ns", "task", m.ID, m.Role, m.ExecutionID, m.Attempt); err != nil {
		t.Fatal(err)
	}
	m.Workflow.Repositories = map[string]task.RepositoryCheckout{"app": {Branch: "tasks/task/member"}}
	g.record.Results = []graph.ResultRef{{ID: "saved-result"}}
	m.Materialized, m.StopRequested, m.RecoveryRequested = true, true, true
	m.State = task.Closed
	if err := a.resume(t.Context(), TaskInput{Namespace: "ns", TaskID: "task"}, s.record); err != nil {
		t.Fatal(err)
	}
	if len(g.replacementContinuations) != 1 {
		t.Fatal("replacement not admitted")
	}
	var refs struct {
		Results     []string `json:"result_ids"`
		Instruction string   `json:"instruction"`
	}
	if err := json.Unmarshal([]byte(g.replacementContinuations[0]), &refs); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(refs.Results, []string{"saved-result"}) || !strings.Contains(refs.Instruction, "pushed branch") {
		t.Fatalf("incorrect recovery context: %+v", refs)
	}
}

func TestSupersededPauseResumesWithRetainedWorkspaceWarning(t *testing.T) {
	a, s, g := newActivitiesFixture(t)
	g.record.Members[0].Workflow.Repositories = map[string]task.RepositoryCheckout{"app": {BaseCommit: "baseline"}}
	m := &g.record.Members[0]
	m.State, m.Reason = task.Closed, task.PauseWorkspaceRetainedReason
	m.StopRequested, m.Materialized, m.ResourcesRetained = true, true, true
	d := a.Commands.(*durable.Service)
	if err := d.RegisterWork(t.Context(), "ns", "task", m.ID, m.Role, m.ExecutionID, m.Attempt); err != nil {
		t.Fatal(err)
	}
	if err := a.resume(t.Context(), TaskInput{Namespace: "ns", TaskID: "task"}, s.record); err != nil {
		t.Fatal(err)
	}
	if len(g.replacementContinuations) != 1 || !strings.Contains(g.replacementContinuations[0], "previous sandbox was retained") {
		t.Fatalf("resume omitted the retained sandbox: %v", g.replacementContinuations)
	}
}

func TestActivitiesRecoveryCapacityDoesNotBlockIndependentWorkOrDeadline(t *testing.T) {
	a, s, g := newActivitiesFixture(t)
	d := a.Commands.(*durable.Service)
	// A resumed pause has granted Running but still needs replacement. Its
	// blocked projection must retain that intent across subsequent observations.
	s.record.State = durable.Paused
	g.record.Members[0].State = task.Closed
	g.record.Members[0].Materialized = true
	g.record.Members[0].StopRequested = true
	g.record.Members = append(g.record.Members,
		graph.Member{ID: "live", Role: "worker", ExecutionID: "live-attempt", Attempt: 1, State: task.Running, Materialized: true},
		graph.Member{ID: "recoverable", Role: "worker", ExecutionID: "recoverable-attempt", Attempt: 1, State: task.Closed, Materialized: true, StopRequested: true, RecoveryRequested: true},
	)
	for _, m := range g.record.Members {
		if err := d.RegisterWork(t.Context(), "ns", "task", m.ID, m.Role, m.ExecutionID, m.Attempt); err != nil {
			t.Fatal(err)
		}
	}
	g.replacementErrors = map[string]error{"member": task.ErrCapacity}
	input := TaskInput{Namespace: "ns", TaskID: "task"}
	control, err := a.Control(t.Context(), input)
	if err != nil {
		t.Fatal(err)
	}
	if control.Paused || control.Cancelled || s.record.State != "blocked" {
		t.Fatal("member quota exhaustion stopped task control")
	}
	if len(g.replacementMembers) != 2 || g.replacementMembers[1] != "recoverable" {
		t.Fatal("first quota failure prevented independent recovery")
	}
	if _, err := a.Control(t.Context(), input); err != nil {
		t.Fatal(err)
	}
	if s.record.State != "blocked" || len(g.replacementMembers) != 4 {
		t.Fatal("blocked projection lost pending recovery intent")
	}
	snapshot, err := a.Snapshot(t.Context(), input)
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Members) != 1 || snapshot.Members[0].ID != "live" {
		t.Fatalf("independent live member disappeared: %+v", snapshot.Members)
	}
	live := MemberInput{Task: input, MemberID: "live", ExecutionID: "live-attempt"}
	if err := a.Advance(t.Context(), live); err != nil {
		t.Fatal(err)
	}
	s.record.Deadline = time.Now().Add(-time.Second)
	if err := a.Expire(t.Context(), input); err != nil {
		t.Fatal(err)
	}
	control, err = a.Control(t.Context(), input)
	if err != nil {
		t.Fatal(err)
	}
	if !control.Cancelled || s.record.DesiredState != durable.Expired {
		t.Fatal("blocked recovery prevented task expiry")
	}
	if a.Advance(t.Context(), live) == nil || g.advances != 1 {
		t.Fatal("deadline allowed further work")
	}
}

func TestDeadlineContractDeadlineStopsPausedHumanWaitAndKeepsCleanupSeparate(t *testing.T) {
	a, store, g := newActivitiesFixture(t)
	deadline := time.Now().Add(-time.Second).UTC()
	store.record.ContractVersion = task.DeadlineContract
	store.record.Deadline = deadline
	store.record.DesiredState, store.record.State = durable.Paused, durable.Paused
	store.record.Questions = []durable.Question{{ID: "question", MemberID: "member", WorkItemIDs: []string{"member"}}}
	g.record.Workflow.ContractVersion = task.DeadlineContract
	g.record.Deadline = deadline
	g.record.Members[0].Materialized = true
	input := TaskInput{ContractVersion: task.DeadlineContract, Namespace: "ns", TaskID: "task", Episode: 100}
	member := MemberInput{Task: input, MemberID: "member", ExecutionID: "attempt", Cleanup: true}

	control, err := a.Control(t.Context(), input)
	if err != nil || !control.Cancelled || store.record.State != durable.Expired {
		t.Fatalf("expiry not committed: control=%+v state=%s error=%v", control, store.record.State, err)
	}
	snapshot, err := a.Snapshot(t.Context(), input)
	if err != nil || !snapshot.Stopping || snapshot.Closed || !snapshot.Deadline.Equal(deadline) {
		t.Fatalf("expiry lost deadline or appeared cleaned up: snapshot=%+v error=%v", snapshot, err)
	}
	if err := a.Advance(t.Context(), member); err == nil || g.advances != 0 {
		t.Fatal("expired attempt was advanced")
	}
	if err := a.Cleanup(t.Context(), member); err != nil || g.cleanupCalls != 1 {
		t.Fatalf("open question or absent Git evidence prevented expiry cleanup: calls=%d error=%v", g.cleanupCalls, err)
	}
	g.record.Members[0].State = task.Closed
	snapshot, err = a.Snapshot(t.Context(), input)
	if err != nil || !snapshot.Closed {
		t.Fatalf("confirmed cleanup did not reach finalization: snapshot=%+v error=%v", snapshot, err)
	}
	if err := a.Finalize(t.Context(), input); err != nil || store.record.State != durable.Expired || len(store.record.Questions) != 1 {
		t.Fatalf("finalization changed expiry or evidence: state=%s error=%v", store.record.State, err)
	}
}

func TestDeadlineContractSnapshotPagesPastLegacyConcurrencyLimit(t *testing.T) {
	a, _, g := newActivitiesFixture(t)
	g.record.Workflow.ContractVersion = task.DeadlineContract
	g.record.Members = nil
	for i := range 300 {
		id := strconv.Itoa(i)
		g.record.Members = append(g.record.Members, graph.Member{ID: id, ExecutionID: id, State: task.Running, Materialized: i%2 == 0})
	}
	in := TaskInput{ContractVersion: task.DeadlineContract, Namespace: "ns", TaskID: "task"}
	seen := 0
	for {
		snapshot, err := a.Snapshot(t.Context(), in)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range snapshot.Members {
			if m.ID != strconv.Itoa(seen) {
				t.Fatalf("schedule omitted or repeated member at offset %d: %s", seen, m.ID)
			}
			seen++
		}
		if snapshot.NextMember == 0 {
			break
		}
		if seen > 300 {
			t.Fatal("sweep failed to reach its original watermark")
		}
		in.NextMember, in.MemberPageEnd = snapshot.NextMember, snapshot.MemberPageEnd
		g.record.Members = append(g.record.Members, graph.Member{ID: "appended", State: task.Accepted})
	}
	if seen != 300 {
		t.Fatalf("scheduled %d of 300 assignments", seen)
	}
}

func TestDeadlineContractCleanupCanFinishAfterDeadlineForAnEarlierResult(t *testing.T) {
	a, store, g := newActivitiesFixture(t)
	store.record.ContractVersion = task.DeadlineContract
	store.record.Deadline = time.Now().Add(-time.Second).UTC()
	store.record.Commands = []durable.Command{
		{Sequence: 1, State: durable.Saved, Receipt: durable.Receipt{ID: "resume-command"}, Input: durable.CommandInput{Kind: "resume"}},
	}
	g.record.Workflow.ContractVersion = task.DeadlineContract
	g.record.Deadline = store.record.Deadline
	g.record.WorkRevision, g.record.CompletedRevision = 1, 1
	g.record.LatestResultID = "final-result"
	g.record.Results = []graph.ResultRef{{ID: "final-result", Outcome: "success"}}
	input := TaskInput{ContractVersion: task.DeadlineContract, Namespace: "ns", TaskID: "task"}

	if _, err := a.Control(t.Context(), input); err != nil || g.record.StopRequested {
		t.Fatalf("settled completion rejected or expired: stopping=%v, error=%v", g.record.StopRequested, err)
	}
	snapshot, err := a.Snapshot(t.Context(), input)
	if err != nil || !snapshot.Completed || snapshot.Closed {
		t.Fatalf("settled result lost or closure reported too early: snapshot=%+v error=%v", snapshot, err)
	}
	g.record.Members[0].State = task.Closed
	if err := a.Finalize(t.Context(), input); err != nil || store.record.State != "completed" || store.record.Commands[0].State != durable.Rejected {
		t.Fatalf("settled result did not finalize after cleanup: state=%s error=%v", store.record.State, err)
	}
}

func TestInspectionCleanupPurgesCurrentAndPriorAndKeepsExpiredOutcome(t *testing.T) {
	a, state, g := newActivitiesFixture(t)
	deadline := time.Now().Add(-time.Hour)
	state.record.ContractVersion = task.DeadlineContract
	state.record.InspectionRetention = true
	state.record.Deadline = deadline
	state.record.State = durable.Expired
	state.record.DesiredState = durable.Expired
	g.record.Workflow.ContractVersion = task.DeadlineContract
	g.record.Workflow.InspectionRetention = true
	g.record.Deadline = deadline
	g.record.Members[0].State = task.Closed
	g.record.Members[0].ResourcesRetained = true
	g.record.Members[0].PriorExecutions = []graph.ExecutionRef{
		{ID: "prior-attempt", ResourcesRetained: true},
	}
	input := TaskInput{InspectionRetention: true, ContractVersion: task.DeadlineContract, Namespace: "ns", TaskID: "task"}
	snapshot, err := a.Snapshot(t.Context(), input)
	if err != nil || !snapshot.KeepOpen || !snapshot.Closed || !snapshot.LogicalTerminal || len(snapshot.Members) != 0 {
		t.Fatalf("expired retention snapshot = %+v, %v", snapshot, err)
	}
	if err := a.Cleanup(t.Context(), MemberInput{Task: input, Purge: true, MemberID: "member", ExecutionID: "attempt"}); err == nil {
		t.Fatal("inspection retention authorized cleanup without a durable command")
	}
	service := a.Commands.(*durable.Service)
	receipt, created, err := service.Command(t.Context(), "ns", "task", "operator", "cleanup-request", durable.CommandInput{Kind: "cleanup"})
	if err != nil || !created {
		t.Fatalf("cleanup command rejected after expiry: %v", err)
	}
	for _, expected := range []string{"attempt", "prior-attempt"} {
		if _, err := a.Control(t.Context(), input); err != nil {
			t.Fatal(err)
		}
		if state.record.Commands[0].State == durable.Applied {
			t.Fatal("cleanup applied while resources remained")
		}
		snapshot, err := a.Snapshot(t.Context(), input)
		if err != nil || len(snapshot.Members) != 1 || snapshot.Members[0].ExecutionID != expected || !snapshot.Members[0].Purge {
			t.Fatalf("cleanup did not schedule %s: snapshot=%+v err=%v", expected, snapshot, err)
		}
		ref := snapshot.Members[0]
		if err := a.Cleanup(t.Context(), MemberInput{Task: input, MemberID: ref.ID, ExecutionID: ref.ExecutionID, Purge: true}); err != nil {
			t.Fatal(err)
		}
		input.InspectionCleanupSweep++
	}
	if _, err := a.Control(t.Context(), input); err != nil {
		t.Fatal(err)
	}
	snapshot, err = a.Snapshot(t.Context(), input)
	if err != nil || !snapshot.Closed || snapshot.KeepOpen ||
		state.record.State != durable.Expired || state.record.Commands[0].State != durable.Applied ||
		state.record.Commands[0].Receipt.ID != receipt.ID || !state.record.Deadline.Equal(deadline) {
		t.Fatalf("cleanup changed expiry or unsettled ownership: snapshot=%+v state=%s err=%v", snapshot, state.record.State, err)
	}
}

func TestInspectionCleanupCancelsPendingHumanTask(t *testing.T) {
	for _, name := range []string{"unstarted", "quiescence pending with retained predecessor"} {
		t.Run(name, func(t *testing.T) {
			a, state, g := newActivitiesFixture(t)
			deadline := time.Now().Add(time.Hour)
			state.record.ContractVersion = task.DeadlineContract
			state.record.InspectionRetention = true
			state.record.Deadline = deadline
			state.record.Questions = []durable.Question{{ID: "pending-question", MemberID: "member"}}
			g.record.Workflow.ContractVersion = task.DeadlineContract
			g.record.Workflow.InspectionRetention = true
			g.record.Deadline = deadline
			g.record.Members[0].State = task.Accepted
			purgeCount := 1
			if name != "unstarted" {
				g.record.Members[0].State = task.Stopping
				g.record.Members[0].Materialized = true
				g.record.Members[0].PriorExecutions = []graph.ExecutionRef{{ID: "predecessor", ResourcesRetained: true}}
				purgeCount++
			}
			service := a.Commands.(*durable.Service)
			_, _, err := service.Command(t.Context(), "ns", "task", "operator", "cleanup-request", durable.CommandInput{Kind: "cleanup"})
			if err != nil {
				t.Fatal(err)
			}
			input := TaskInput{Namespace: "ns", TaskID: "task", InspectionRetention: true, ContractVersion: task.DeadlineContract}
			for range purgeCount {
				if _, err := a.Control(t.Context(), input); err != nil {
					t.Fatal(err)
				}
				if state.record.Commands[0].State == durable.Applied {
					t.Fatal("cleanup applied before active and prior attempts reconciled")
				}
				snapshot, err := a.Snapshot(t.Context(), input)
				if err != nil || len(snapshot.Members) != 1 || !snapshot.Members[0].Purge {
					t.Fatalf("active attempt must purge, not wait for quiescence: %+v, %v", snapshot, err)
				}
				ref := snapshot.Members[0]
				if err := a.Cleanup(t.Context(), MemberInput{Task: input, MemberID: ref.ID, ExecutionID: ref.ExecutionID, Purge: true}); err != nil {
					t.Fatal(err)
				}
				input.InspectionCleanupSweep++
			}
			if _, err := a.Control(t.Context(), input); err != nil {
				t.Fatal(err)
			}
			snapshot, err := a.Snapshot(t.Context(), input)
			if err != nil || !snapshot.Closed || !snapshot.LogicalTerminal || snapshot.KeepOpen || state.record.State != durable.Cancelled ||
				state.record.Commands[0].State != durable.Applied || len(state.record.Questions) != 1 {
				t.Fatalf("cleanup did not settle a waiting task: state=%s snapshot=%+v err=%v", state.record.State, snapshot, err)
			}
		})
	}
}

func TestInspectionTerminalWithoutResourcesAwaitsCleanupReceipt(t *testing.T) {
	a, state, g := newActivitiesFixture(t)
	state.record.ContractVersion = task.DeadlineContract
	state.record.InspectionRetention = true
	state.record.Deadline = time.Now().Add(time.Hour)
	state.record.State, state.record.DesiredState = durable.Cancelled, durable.Cancelled
	g.record.Workflow.ContractVersion = task.DeadlineContract
	g.record.Workflow.InspectionRetention = true
	g.record.State = "closed"
	g.record.Members[0].State = task.Closed
	input := TaskInput{Namespace: "ns", TaskID: "task", InspectionRetention: true, ContractVersion: task.DeadlineContract}
	view, err := a.Snapshot(t.Context(), input)
	if err != nil || !view.KeepOpen || !view.LogicalTerminal || len(view.Members) != 0 {
		t.Fatalf("terminal task with no resources lost its inspection supervisor: %+v %v", view, err)
	}
	service := a.Commands.(*durable.Service)
	command := durable.CommandInput{Kind: "cleanup"}
	original, _, err := service.Command(t.Context(), "ns", "task", "operator", "cleanup-request", command)
	if err != nil {
		t.Fatal(err)
	}
	view, err = a.Snapshot(t.Context(), input)
	if err != nil || !view.KeepOpen || view.Closed {
		t.Fatalf("saved cleanup exited before applying its receipt: %+v %v", view, err)
	}
	if _, err := a.Control(t.Context(), input); err != nil {
		t.Fatal(err)
	}
	view, err = a.Snapshot(t.Context(), input)
	if err != nil || view.KeepOpen || !view.Closed {
		t.Fatalf("inspection supervisor did not finish after applied cleanup: %+v %v", view, err)
	}
	if replay, fresh, err := service.Command(t.Context(), "ns", "task", "operator", "cleanup-request", command); err != nil || fresh || replay.ID != original.ID {
		t.Fatalf("original cleanup receipt did not replay after closure: %+v %t %v", replay, fresh, err)
	}
}

func TestQuiescenceChecksWholeGraph(t *testing.T) {
	a, state, g := newActivitiesFixture(t)
	deadline := time.Now().Add(time.Hour)
	state.record.ContractVersion = task.DeadlineContract
	state.record.Deadline = deadline
	state.record.Questions = []durable.Question{{ID: "question", WorkItemIDs: []string{"member", "parked"}}}
	g.record.Workflow.ContractVersion = task.DeadlineContract
	g.record.Deadline = deadline
	g.record.Members[0].State = task.Closed
	g.record.Members[0].StopRequested = true
	g.record.Members[0].WaitingForAnswer = true
	g.record.Members = append(g.record.Members,
		graph.Member{ID: "parked", State: task.Accepted, UnstartedSuspended: true},
		graph.Member{ID: "outside-page", State: task.Closed},
	)
	input := TaskInput{Namespace: "ns", TaskID: "task", NextMember: 2, MemberPageEnd: 3}
	assertQuiescent := func(want bool) {
		t.Helper()
		snapshot, err := a.Snapshot(t.Context(), input)
		if err != nil || snapshot.WaitForCommand != want {
			t.Fatalf("wait=%t want=%t snapshot=%+v err=%v", snapshot.WaitForCommand, want, snapshot, err)
		}
	}
	assertQuiescent(true)
	state.record.DesiredState, state.record.State = durable.Paused, durable.Paused
	state.record.Questions = nil
	assertQuiescent(true)
	state.record.DesiredState, state.record.State = durable.Running, durable.Running
	state.record.Questions = []durable.Question{{ID: "question", WorkItemIDs: []string{"member", "parked"}}}
	g.record.Members[0].State = task.Running
	assertQuiescent(false)
	g.record.Members[0].State = task.Closed
	g.record.Members[0].RecoveryRequested = true
	assertQuiescent(false)
	g.record.Members[0].RecoveryRequested = false
	state.record.Commands = []durable.Command{{State: durable.Delivered}}
	assertQuiescent(false)
	state.record.Commands = nil
	g.record.Members[1].Materialized = true
	assertQuiescent(false)
}

func TestHostedPauseDoesNotRequireRepositoryCheckout(t *testing.T) {
	a, s, g := newActivitiesFixture(t)
	s.record.DesiredState = durable.Paused
	g.record.Members[0].Materialized = true
	g.record.Members[0].Workflow.Binding.Mode = task.Hosted
	input := MemberInput{Task: TaskInput{Namespace: "ns", TaskID: "task"}, MemberID: "member", ExecutionID: "attempt"}
	if err := a.Cleanup(t.Context(), input); err != nil {
		t.Fatalf("hosted pause requires a repository checkout: %v", err)
	}
	if g.cleanupCalls != 1 {
		t.Fatal("hosted session was not stopped")
	}
}

func TestHostedRecoveryUsesSavedEvidenceWithoutRepositoryCheckout(t *testing.T) {
	a, s, g := newActivitiesFixture(t)
	m := &g.record.Members[0]
	m.Materialized, m.StopRequested, m.RecoveryRequested = true, true, true
	m.State = task.Closed
	m.Workflow.Binding.Mode = task.Hosted
	if err := a.Commands.RegisterWork(t.Context(), "ns", "task", m.ID, m.Role, m.ExecutionID, m.Attempt); err != nil {
		t.Fatal(err)
	}
	if err := a.resume(t.Context(), TaskInput{Namespace: "ns", TaskID: "task"}, s.record); err != nil {
		t.Fatalf("hosted recovery requires a repository checkout: %v", err)
	}
	if len(g.replacementMembers) != 1 || g.replacementMembers[0] != m.ID {
		t.Fatal("hosted attempt was not replaced")
	}
}
