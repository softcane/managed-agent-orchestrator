package durable

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

type memoryStore struct {
	mu                  sync.Mutex
	record              Task
	loseAcknowledgement bool
}

func (s *memoryStore) Get(_ context.Context, namespace, id string) (Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if namespace != s.record.Namespace || id != s.record.ID {
		return Task{}, task.ErrNotFound
	}
	return clone(s.record), nil
}
func (s *memoryStore) Save(_ context.Context, record Task, revision int64) (Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if revision != s.record.Revision {
		return Task{}, task.ErrConflict
	}
	if err := ValidateUpdateAt(s.record, record, time.Now()); err != nil {
		return Task{}, err
	}
	record.Revision++
	s.record = clone(record)
	if s.loseAcknowledgement {
		s.loseAcknowledgement = false
		return Task{}, task.ErrUnavailable
	}
	return clone(record), nil
}
func clone(t Task) Task {
	b, _ := json.Marshal(t)
	var result Task
	_ = json.Unmarshal(b, &result)
	return result
}
func fixture(t *testing.T) (*Service, *memoryStore) {
	t.Helper()
	store := &memoryStore{record: Task{ID: "task", Namespace: "ns", Backend: Backend, Revision: 1, DesiredState: Running, State: Running, ContractVersion: task.DeadlineContract, Deadline: time.Now().Add(time.Hour), CreatedAt: time.Now().UTC()}}
	svc, err := NewService(store)
	if err != nil {
		t.Fatal(err)
	}
	return svc, store
}

func TestCommandLostAcknowledgementAndOriginalReceipt(t *testing.T) {
	t.Parallel()
	s, store := fixture(t)
	ctx := t.Context()
	store.loseAcknowledgement = true
	if _, _, err := s.Command(ctx, "ns", "task", "alice", "pause-1", CommandInput{Kind: "pause"}); !errors.Is(err, task.ErrUnavailable) {
		t.Fatalf("lost acknowledgment = %v", err)
	}
	original, fresh, err := s.Command(ctx, "ns", "task", "alice", "pause-1", CommandInput{Kind: "pause"})
	if err != nil || fresh || original.State != Saved {
		t.Fatalf("original retry = %#v %t %v", original, fresh, err)
	}
	if err := s.ApplyCommand(ctx, "ns", "task", original.ID); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("applied before cleanup = %v", err)
	}
	if err := s.SetState(ctx, "ns", "task", Paused); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := s.ApplyCommand(ctx, "ns", "task", original.ID); err != nil {
			t.Fatal(err)
		}
	}
	replay, fresh, err := s.Command(ctx, "ns", "task", "alice", "pause-1", CommandInput{Kind: "pause"})
	if err != nil || fresh || !reflect.DeepEqual(replay, original) {
		t.Fatalf("receipt changed after application: %#v %v", replay, err)
	}
	state, err := s.Get(ctx, "ns", "task")
	if err != nil || len(state.Commands) != 1 || state.Commands[0].State != Applied || state.AppliedSequence != 1 || len(state.Audit) != 2 {
		t.Fatalf("application not idempotent: %#v %v", state, err)
	}
	if _, _, err := s.Command(ctx, "ns", "task", "mallory", "pause-1", CommandInput{Kind: "pause"}); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("actor changed under request ID: %v", err)
	}
	if _, _, err := s.Command(ctx, "other", "task", "alice", "pause-1", CommandInput{Kind: "pause"}); !errors.Is(err, task.ErrNotFound) {
		t.Fatalf("cross namespace: %v", err)
	}
}

func TestQuestionRestartAndDuplicateAnswer(t *testing.T) {
	t.Parallel()
	s, store := fixture(t)
	ctx := t.Context()
	if err := s.RegisterWork(ctx, "ns", "task", "worker", "analyst", "execution-1", 1); err != nil {
		t.Fatal(err)
	}
	question, err := s.Ask(ctx, "ns", "task", "worker", 1, Question{ID: "question", Text: "Which scope?", WorkItemIDs: []string{"worker"}})
	if err != nil {
		t.Fatal(err)
	}
	s, err = NewService(store)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Command(ctx, "ns", "task", "alice", "wrong", CommandInput{Kind: "answer", QuestionID: "missing", Text: "scope"}); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("uncorrelated answer: %v", err)
	}
	a, _, err := s.Command(ctx, "ns", "task", "alice", "answer-a", CommandInput{Kind: "answer", QuestionID: question.ID, Text: "narrow scope"})
	if err != nil {
		t.Fatal(err)
	}
	b, _, err := s.Command(ctx, "ns", "task", "bob", "answer-b", CommandInput{Kind: "answer", QuestionID: question.ID, Text: "broad scope"})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.ApplyCommand(ctx, "ns", "task", b.ID); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("out-of-order command: %v", err)
	}
	if err := s.ApplyCommand(ctx, "ns", "task", a.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.ApplyCommand(ctx, "ns", "task", b.ID); err != nil {
		t.Fatal(err)
	}
	record, err := s.Get(ctx, "ns", "task")
	if err != nil {
		t.Fatal(err)
	}
	if record.Questions[0].Answer != "narrow scope" || record.Questions[0].AnsweredBy != "alice" || record.Questions[0].CommandID != a.ID || record.Commands[1].State != Rejected {
		t.Fatalf("answer overwritten: %#v", record)
	}
}

func TestRevocationFencesStaleAttemptAndCancellation(t *testing.T) {
	t.Parallel()
	s, _ := fixture(t)
	ctx := t.Context()
	if err := s.RegisterWork(ctx, "ns", "task", "coordinator", "coordinator", "first", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SavePlan(ctx, "ns", "task", "coordinator", 1, Plan{ID: "plan-1", Text: "Try approach A", Objections: []string{"unverified assumption"}}); err != nil {
		t.Fatal(err)
	}
	if err := s.RegisterWork(ctx, "ns", "task", "coordinator", "coordinator", "second", 2); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("replacement before revoke: %v", err)
	}
	if err := s.RevokeWork(ctx, "ns", "task", "coordinator", 1); err != nil {
		t.Fatal(err)
	}
	if err := s.RegisterWork(ctx, "ns", "task", "coordinator", "coordinator", "second", 2); err != nil {
		t.Fatal(err)
	}
	if err := s.AttemptAllowed(ctx, "ns", "task", "coordinator", 1); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("stale publication: %v", err)
	}
	if _, err := s.SavePlan(ctx, "ns", "task", "coordinator", 2, Plan{ID: "plan-2", Text: "Try approach B", Abandoned: []string{"A disproved"}}); err != nil {
		t.Fatal(err)
	}
	cancel, _, err := s.Command(ctx, "ns", "task", "alice", "cancel", CommandInput{Kind: "cancel"})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.AttemptAllowed(ctx, "ns", "task", "coordinator", 2); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("cancel did not immediately fence: %v", err)
	}
	if _, _, err := s.Command(ctx, "ns", "task", "alice", "resume", CommandInput{Kind: "resume"}); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("cancel resumed: %v", err)
	}
	if err := s.SetState(ctx, "ns", "task", Cancelled); err != nil {
		t.Fatal(err)
	}
	if err := s.ApplyCommand(ctx, "ns", "task", cancel.ID); err != nil {
		t.Fatal(err)
	}
	record, err := s.Get(ctx, "ns", "task")
	if err != nil || len(record.Plans) != 2 || len(record.WorkItems[0].Attempts) != 2 || record.Plans[0].Objections[0] != "unverified assumption" {
		t.Fatalf("lost prior evidence: %#v %v", record, err)
	}
}

func TestConcurrentDuplicateCommand(t *testing.T) {
	t.Parallel()
	s, _ := fixture(t)
	var group sync.WaitGroup
	results := make(chan Receipt, 8)
	errs := make(chan error, 8)
	for range 8 {
		group.Go(func() {
			r, _, err := s.Command(t.Context(), "ns", "task", "alice", "request", CommandInput{Kind: "pause"})
			results <- r
			errs <- err
		})
	}
	group.Wait()
	close(results)
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	var first Receipt
	for r := range results {
		if first.ID == "" {
			first = r
		} else if !reflect.DeepEqual(first, r) {
			t.Fatal("concurrent retry changed receipt")
		}
	}
	record, err := s.Get(t.Context(), "ns", "task")
	if err != nil || len(record.Commands) != 1 {
		t.Fatalf("duplicates = %d, %v", len(record.Commands), err)
	}
}

func TestReviewRequiresIndependentCurrentAttempt(t *testing.T) {
	t.Parallel()
	s, _ := fixture(t)
	ctx := t.Context()
	if err := s.RegisterWork(ctx, "ns", "task", "author", "worker", "author-1", 1); err != nil {
		t.Fatal(err)
	}
	if err := s.RegisterWork(ctx, "ns", "task", "reviewer", "auditor", "reviewer-1", 1); err != nil {
		t.Fatal(err)
	}
	review := Review{ID: "review", ResultID: "saved-result", AuthorMemberID: "author", RequestDigest: "review-input", Approved: true}
	if _, err := s.SaveReview(ctx, "ns", "task", "author", 1, review); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("author reviewed self: %v", err)
	}
	original, err := s.SaveReview(ctx, "ns", "task", "reviewer", 1, review)
	if err != nil {
		t.Fatal(err)
	}
	replay, err := s.SaveReview(ctx, "ns", "task", "reviewer", 1, review)
	if err != nil || !reflect.DeepEqual(original, replay) {
		t.Fatalf("review receipt changed: %v", err)
	}
	changed := review
	changed.ResultID = "different"
	if _, err := s.SaveReview(ctx, "ns", "task", "reviewer", 1, changed); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("review rebound to another candidate: %v", err)
	}
	if err := s.RevokeWork(ctx, "ns", "task", "reviewer", 1); err != nil {
		t.Fatal(err)
	}
	review.ID = "late"
	if _, err := s.SaveReview(ctx, "ns", "task", "reviewer", 1, review); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("stale reviewer published: %v", err)
	}
}

func TestQueuedResumeCannotOverrideNewerPause(t *testing.T) {
	t.Parallel()
	s, _ := fixture(t)
	ctx := t.Context()
	var commands []Receipt
	for i, kind := range []string{"pause", "resume", "pause"} {
		r, _, err := s.Command(ctx, "ns", "task", "alice", []string{"first", "second", "third"}[i], CommandInput{Kind: kind})
		if err != nil {
			t.Fatal(err)
		}
		commands = append(commands, r)
	}
	if err := s.SetState(ctx, "ns", "task", Paused); err != nil {
		t.Fatal(err)
	}
	for _, command := range commands {
		if err := s.ApplyCommand(ctx, "ns", "task", command.ID); err != nil {
			t.Fatal(err)
		}
		record, err := s.Get(ctx, "ns", "task")
		if err != nil || record.DesiredState != Paused {
			t.Fatalf("resume reopened mutations past a saved pause: %s %v", record.DesiredState, err)
		}
	}
}

func TestCancelRejectsUnappliedAnswer(t *testing.T) {
	t.Parallel()
	s, _ := fixture(t)
	ctx := t.Context()
	if err := s.RegisterWork(ctx, "ns", "task", "worker", "analyst", "exec", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Ask(ctx, "ns", "task", "worker", 1, Question{ID: "q", Text: "Continue?"}); err != nil {
		t.Fatal(err)
	}
	answer, _, err := s.Command(ctx, "ns", "task", "alice", "answer", CommandInput{Kind: "answer", QuestionID: "q", Text: "yes"})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Command(ctx, "ns", "task", "alice", "cancel", CommandInput{Kind: "cancel"}); err != nil {
		t.Fatal(err)
	}
	if err := s.ApplyCommand(ctx, "ns", "task", answer.ID); err != nil {
		t.Fatal(err)
	}
	record, err := s.Get(ctx, "ns", "task")
	if err != nil || record.Commands[0].State != Rejected || record.Questions[0].CommandID != "" {
		t.Fatalf("answer applied despite cancel: %#v %v", record, err)
	}
}

func TestTerminalOutcomeAndConcurrentCancel(t *testing.T) {
	t.Parallel()
	for _, state := range []string{"completed", "failed", "incomplete"} {
		t.Run(state, func(t *testing.T) {
			s, _ := fixture(t)
			ctx := t.Context()
			if err := s.SetState(ctx, "ns", "task", state); err != nil {
				t.Fatal(err)
			}
			if _, _, err := s.Command(ctx, "ns", "task", "alice", "resume", CommandInput{Kind: "resume"}); !errors.Is(err, task.ErrConflict) {
				t.Fatalf("terminal task reopened: %v", err)
			}
			if err := s.SetState(ctx, "ns", "task", Running); !errors.Is(err, task.ErrConflict) {
				t.Fatalf("terminal state overwritten: %v", err)
			}
			s, _ = fixture(t)
			if _, _, err := s.Command(ctx, "ns", "task", "alice", "cancel", CommandInput{Kind: "cancel"}); err != nil {
				t.Fatal(err)
			}
			if err := s.SetState(ctx, "ns", "task", state); !errors.Is(err, task.ErrConflict) {
				t.Fatalf("completion overtook cancellation: %v", err)
			}
		})
	}
}

func TestCallerCannotUseReservedCommandKey(t *testing.T) {
	t.Parallel()
	s, store := fixture(t)
	if _, _, err := s.Command(t.Context(), "ns", "task", "Alice Ångström", "system/deadline/0", CommandInput{Kind: "resume"}); !errors.Is(err, task.ErrInvalid) {
		t.Fatalf("caller reserved system key: %v", err)
	}
	if len(store.record.Commands) != 0 {
		t.Fatal("reserved command key reached persistence")
	}
}

func TestPermanentAnswerRejectionDoesNotBlockCancellation(t *testing.T) {
	t.Parallel()
	s, _ := fixture(t)
	ctx := t.Context()
	if err := s.RegisterWork(ctx, "ns", "task", "worker", "worker", "first", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Ask(ctx, "ns", "task", "worker", 1, Question{ID: "question", Text: "Which scope?"}); err != nil {
		t.Fatal(err)
	}
	answer, _, err := s.Command(ctx, "ns", "task", "alice", "answer", CommandInput{Kind: "answer", QuestionID: "question", Text: "Narrow"})
	if err != nil {
		t.Fatal(err)
	}
	cancel, _, err := s.Command(ctx, "ns", "task", "alice", "cancel", CommandInput{Kind: "cancel"})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := s.RejectCommand(ctx, "ns", "task", answer.ID, "message_capacity_exceeded"); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.SetState(ctx, "ns", "task", Cancelled); err != nil {
		t.Fatal(err)
	}
	if err := s.ApplyCommand(ctx, "ns", "task", cancel.ID); err != nil {
		t.Fatal(err)
	}
	record, err := s.Get(ctx, "ns", "task")
	if err != nil || record.Questions[0].CommandID != "" || record.Commands[0].Reason != "message_capacity_exceeded" || record.Commands[1].State != Applied {
		t.Fatalf("rejection blocked cleanup or invented answer: %+v %v", record, err)
	}
}

func TestRestorationIdentityIsImmutableAndAttemptScoped(t *testing.T) {
	t.Parallel()
	s, _ := fixture(t)
	ctx := t.Context()
	if err := s.RegisterWork(ctx, "ns", "task", "worker", "worker", "first", 1); err != nil {
		t.Fatal(err)
	}
	original, err := s.SaveRestoration(ctx, "ns", "task", "worker", 1, "pod-uid", "storage")
	if err != nil {
		t.Fatal(err)
	}
	replay, err := s.SaveRestoration(ctx, "ns", "task", "worker", 1, "pod-uid", "storage")
	if err != nil || !reflect.DeepEqual(original, replay) {
		t.Fatal("restoration retry changed receipt")
	}
	if _, err := s.SaveRestoration(ctx, "ns", "task", "worker", 1, "pod-uid", "changed"); !errors.Is(err, task.ErrConflict) {
		t.Fatal("changed storage accepted for same workspace")
	}
	if err := s.RevokeWork(ctx, "ns", "task", "worker", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SaveRestoration(ctx, "ns", "task", "worker", 1, "new-pod", "storage"); !errors.Is(err, task.ErrConflict) {
		t.Fatal("stale attempt authorized executor release")
	}
}

func TestTerminalOutcomeSettlesPreviouslyAcceptedCommands(t *testing.T) {
	t.Parallel()
	s, _ := fixture(t)
	ctx := t.Context()
	if err := s.RegisterWork(ctx, "ns", "task", "worker", "worker", "first", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Ask(ctx, "ns", "task", "worker", 1, Question{ID: "q", Text: "Continue?"}); err != nil {
		t.Fatal(err)
	}
	inputs := []CommandInput{{Kind: "pause"}, {Kind: "resume"}, {Kind: "answer", QuestionID: "q", Text: "yes"}}
	receipts := make([]Receipt, len(inputs))
	for i, input := range inputs {
		r, _, err := s.Command(ctx, "ns", "task", "alice", input.Kind, input)
		if err != nil {
			t.Fatal(err)
		}
		receipts[i] = r
	}
	if err := s.SetState(ctx, "ns", "task", "completed"); err != nil {
		t.Fatal(err)
	}
	if err := s.SetState(ctx, "ns", "task", "completed"); err != nil {
		t.Fatal(err)
	}
	record, err := s.Get(ctx, "ns", "task")
	if err != nil {
		t.Fatal(err)
	}
	if record.AppliedSequence != 3 || len(record.Audit) != 6 || record.Questions[0].CommandID != "" {
		t.Fatalf("terminal command audit incomplete: %+v", record)
	}
	for i, command := range record.Commands {
		if command.State != Rejected || command.Reason != "task_terminal" {
			t.Fatalf("accepted command stranded: %+v", command)
		}
		replay, fresh, err := s.Command(ctx, "ns", "task", "alice", inputs[i].Kind, inputs[i])
		if err != nil || fresh || !reflect.DeepEqual(replay, receipts[i]) {
			t.Fatal("terminal settling changed original receipt")
		}
	}
	if _, _, err := s.Command(ctx, "ns", "task", "alice", "late", CommandInput{Kind: "resume"}); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("new command admitted after terminal: %v", err)
	}
}

func TestElapsedContractRejectsWorkAndPreservesCleanup(t *testing.T) {
	t.Parallel()
	svc, store := fixture(t)
	ctx := t.Context()
	store.record.ContractVersion = task.DeadlineContract
	store.record.Deadline = time.Now().Add(time.Hour)
	if err := svc.RegisterWork(ctx, "ns", "task", "member", "coordinator", "execution", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Ask(ctx, "ns", "task", "member", 1, Question{ID: "question", Text: "approve?"}); err != nil {
		t.Fatal(err)
	}
	command := CommandInput{Kind: "answer", QuestionID: "question", Text: "approved"}
	receipt, created, err := svc.Command(ctx, "ns", "task", "alice", "answer", command)
	if err != nil || !created {
		t.Fatalf("save answer: %v", err)
	}
	// Advance the test fixture past its deadline without sleeping.
	store.record.Deadline = time.Now().Add(-time.Minute)
	if err := svc.AttemptAllowed(ctx, "ns", "task", "member", 1); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("expired attempt authorization = %v", err)
	}
	if _, err := svc.SaveRestoration(ctx, "ns", "task", "member", 1, "pod", "pvc"); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("expired restoration = %v", err)
	}
	if err := svc.ApplyCommand(ctx, "ns", "task", receipt.ID); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("expired answer applied = %v", err)
	}
	if retry, fresh, err := svc.Command(ctx, "ns", "task", "alice", "answer", command); err != nil || fresh || retry != receipt {
		t.Fatalf("original command replay = fresh %v, %v", fresh, err)
	}
	for range 2 {
		if err := svc.SystemExpire(ctx, "ns", "task"); err != nil {
			t.Fatal(err)
		}
	}
	if err := svc.RevokeWork(ctx, "ns", "task", "member", 1); err != nil {
		t.Fatal(err)
	}
	got, err := svc.Get(ctx, "ns", "task")
	if err != nil || got.State != Expired || got.DesiredState != Expired ||
		got.Commands[0].State != Rejected || got.Commands[0].Reason != "deadline_reached" ||
		got.Questions[0].Answer != "" || !got.WorkItems[0].Attempts[0].Revoked {
		t.Fatalf("expired task changed evidence or lost cleanup: %+v, %v", got, err)
	}
}

func TestCleanupCanAcknowledgeEarlierCancellationOrCompletionAfterDeadline(t *testing.T) {
	t.Parallel()
	t.Run("cancel", func(t *testing.T) {
		svc, store := fixture(t)
		ctx := t.Context()
		store.record.ContractVersion = task.DeadlineContract
		store.record.Deadline = time.Now().Add(time.Hour)
		var receipts []Receipt
		for _, kind := range []string{"pause", "resume", "cancel"} {
			receipt, fresh, err := svc.Command(ctx, "ns", "task", "alice", kind, CommandInput{Kind: kind})
			if err != nil || !fresh {
				t.Fatalf("save %s: %v", kind, err)
			}
			receipts = append(receipts, receipt)
		}
		store.record.Deadline = time.Now().Add(-time.Minute)
		if err := svc.SystemExpire(ctx, "ns", "task"); err != nil {
			t.Fatal(err)
		}
		if err := svc.SetState(ctx, "ns", "task", Paused); err != nil {
			t.Fatal(err)
		}
		if err := svc.ApplyCommand(ctx, "ns", "task", receipts[0].ID); err != nil {
			t.Fatal(err)
		}
		if err := svc.ApplyCommand(ctx, "ns", "task", receipts[1].ID); err != nil {
			t.Fatal(err)
		}
		if err := svc.SetState(ctx, "ns", "task", "blocked"); err != nil {
			t.Fatal(err)
		}
		if err := svc.SetState(ctx, "ns", "task", Running); !errors.Is(err, task.ErrConflict) {
			t.Fatalf("blocked cancellation reopened execution: %v", err)
		}
		if err := svc.SetState(ctx, "ns", "task", Cancelled); err != nil {
			t.Fatal(err)
		}
		if err := svc.ApplyCommand(ctx, "ns", "task", receipts[2].ID); err != nil {
			t.Fatal(err)
		}
		got, err := svc.Get(ctx, "ns", "task")
		if err != nil || got.Commands[0].State != Applied || got.Commands[1].State != Rejected ||
			got.Commands[2].State != Applied || got.State != Cancelled {
			t.Fatalf("cancellation after deadline = %+v, %v", got, err)
		}
	})
	t.Run("completion", func(t *testing.T) {
		svc, store := fixture(t)
		store.record.ContractVersion = task.DeadlineContract
		store.record.Deadline = time.Now().Add(-time.Minute)
		if err := svc.SetState(t.Context(), "ns", "task", "completed"); err != nil {
			t.Fatal(err)
		}
		got, err := svc.Get(t.Context(), "ns", "task")
		if err != nil || got.State != "completed" {
			t.Fatalf("completion after deadline = %s, %v", got.State, err)
		}
	})
}

func TestCleanupAfterTerminalOutcomeKeepsOriginalOutcome(t *testing.T) {
	t.Parallel()
	for _, state := range []string{"completed", "failed", Expired, Cancelled} {
		t.Run(state, func(t *testing.T) {
			svc, store := fixture(t)
			ctx := t.Context()
			store.record.ContractVersion = task.DeadlineContract
			store.record.InspectionRetention = true
			store.record.Deadline = time.Now().Add(-time.Minute)
			store.record.State = state
			switch state {
			case Expired, Cancelled:
				store.record.DesiredState = state
			}
			receipt, created, err := svc.Command(ctx, "ns", "task", "owner", "purge", CommandInput{Kind: "cleanup"})
			if err != nil || !created {
				t.Fatalf("cleanup admission: %v, %v", created, err)
			}
			got, err := svc.Get(ctx, "ns", "task")
			if err != nil || got.State != state || !got.CleanupRequested || got.AllowsNewWork(time.Now()) {
				t.Fatalf("cleanup admission did not preserve terminal outcome or fence authority: %v", err)
			}
			if err := svc.ApplyCommand(ctx, "ns", "task", receipt.ID); err != nil {
				t.Fatal(err)
			}
			replayed, created, err := svc.Command(ctx, "ns", "task", "owner", "purge", CommandInput{Kind: "cleanup"})
			if err != nil || created || !reflect.DeepEqual(replayed, receipt) {
				t.Fatalf("cleanup receipt replay: %v, %v", created, err)
			}
			if _, _, err := svc.Command(ctx, "ns", "task", "owner", "another-purge", CommandInput{Kind: "cleanup"}); !errors.Is(err, task.ErrConflict) {
				t.Fatalf("second cleanup would outlive the completed workflow: %v", err)
			}
			if _, _, err := svc.Command(ctx, "ns", "task", "owner", "resume", CommandInput{Kind: "resume"}); !errors.Is(err, task.ErrConflict) {
				t.Fatalf("resume after irreversible cleanup: %v", err)
			}
			got, err = svc.Get(ctx, "ns", "task")
			if err != nil || got.State != state || got.Commands[0].State != Applied {
				t.Fatalf("cleanup application lost outcome: %v", err)
			}
		})
	}
}

func TestRetainedWorkspaceEnablesCleanupWithoutInspectionProfile(t *testing.T) {
	t.Parallel()
	svc, store := fixture(t)
	store.record.WorkspaceRetention = true
	store.record.State = "completed"
	store.record.Deadline = time.Now().Add(-time.Minute)
	withoutRetention := store.record
	withoutRetention.WorkspaceRetention = false
	if err := ValidateUpdateAt(store.record, withoutRetention, time.Now()); !errors.Is(err, task.ErrInvalid) {
		t.Fatalf("retention fence was cleared: %v", err)
	}
	ctx := t.Context()
	receipt, _, err := svc.Command(ctx, "ns", "task", "owner", "purge", CommandInput{Kind: "cleanup"})
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.ApplyCommand(ctx, "ns", "task", receipt.ID); err != nil {
		t.Fatal(err)
	}
	if store.record.State != "completed" || store.record.Commands[0].State != Applied {
		t.Fatal("late workspace cleanup changed the terminal task outcome")
	}
}

func TestActiveCleanupSupersedesPendingCommandsAndFinishesCancellation(t *testing.T) {
	t.Parallel()
	svc, store := fixture(t)
	ctx := t.Context()
	store.record.ContractVersion = task.DeadlineContract
	store.record.Deadline = time.Now().Add(time.Hour)
	if _, _, err := svc.Command(ctx, "ns", "task", "owner", "purge", CommandInput{Kind: "cleanup"}); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("cleanup without retention: %v", err)
	}
	store.record.InspectionRetention = true
	if _, err := svc.Ask(ctx, "ns", "task", "worker", 1, Question{ID: "question", Text: "Confirm target?"}); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("unregistered work published a question: %v", err)
	}
	if err := svc.RegisterWork(ctx, "ns", "task", "worker", "reviewer", "execution", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Ask(ctx, "ns", "task", "worker", 1, Question{ID: "question", Text: "Confirm target?"}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := svc.Command(ctx, "ns", "task", "owner", "answer", CommandInput{Kind: "answer", QuestionID: "question", Text: "Use target A."}); err != nil {
		t.Fatal(err)
	}
	receipt, _, err := svc.Command(ctx, "ns", "task", "owner", "purge", CommandInput{Kind: "cleanup"})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := svc.Command(ctx, "ns", "task", "owner", "resume", CommandInput{Kind: "resume"}); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("resume while cleanup pending: %v", err)
	}
	store.record.Deadline = time.Now().Add(-time.Minute)
	if err := svc.SystemExpire(ctx, "ns", "task"); err != nil {
		t.Fatal(err)
	}
	got, err := svc.Get(ctx, "ns", "task")
	if err != nil || got.State != Running || got.DesiredState != Cancelled ||
		got.Commands[0].State != Rejected || got.Commands[1].State != Saved || got.Questions[0].Answer != "" {
		t.Fatalf("cleanup failed to fence an unresolved question or retain cancellation intent: %v", err)
	}
	if err := svc.ApplyCommand(ctx, "ns", "task", receipt.ID); err != nil {
		t.Fatal(err)
	}
	got, err = svc.Get(ctx, "ns", "task")
	if err != nil || got.State != Cancelled || got.Commands[1].State != Applied {
		t.Fatalf("active cleanup failed to reach terminal cancellation: %v", err)
	}
}
