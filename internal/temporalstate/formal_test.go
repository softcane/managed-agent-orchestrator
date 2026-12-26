//go:build formal

package temporalstate

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	workflowgraph "github.com/softcane/managed-agent-orchestrator/internal/workflow"
	"github.com/softcane/managed-agent-orchestrator/test/formal"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
)

type reservation struct {
	Owner                              string
	RetiredA, RetiredB, GrantA, GrantB bool
}

type claimCase struct {
	reservation
	Phase                        string
	Prior, Held, Closed, Release bool
}

func TestFormalQueue(t *testing.T) {
	rows := formal.Check[claimCase](t, "Queue", "INVARIANTS Exclusive Quarantine NoRetiredOwner SafeRetry Export\nPROPERTY Progress")
	if len(rows) != 50 {
		t.Fatalf("expected 50 queue and execution combinations, got %d", len(rows))
	}
	states := make(map[reservation]bool)
	for row := range rows {
		states[row.reservation] = true
		r := queueRecord()
		if row.Prior {
			r.ClaimPollHistory = []task.PollObservation{emptyObservation()}
		}
		if row.Closed {
			r.State = task.Closed
		}
		switch row.Phase {
		case "idle":
			r.ClaimAttempted = false
		case "owned":
			o := ownedObservation()
			r.ClaimObservation = &o
			r.Claim = task.Claim{ID: o.WorkID, SessionID: o.SessionID}
		case "unknown":
			r.ClaimObservation = &task.PollObservation{Failure: "transport_error"}
		case "intent", "reply": // No reply has been committed.
		default:
			t.Fatalf("unexpected phase %q", row.Phase)
		}
		if queueHeld(r) != row.Held {
			t.Fatalf("queue hold disagrees with model for %+v", row)
		}
		checkRelease(t, r, row.Release)
		if r.ClaimAttempted && row.Prior {
			reset := r
			reset.ClaimAttempted = false
			if preservesClaimEvidence(r, reset) {
				t.Fatalf("old receipt cleared a new poll: %+v", row)
			}
		}
	}
	if len(states) != 8 {
		t.Fatalf("expected all eight reservation states, got %d", len(states))
	}
	for state := range states {
		for _, id := range []string{"a", "b"} {
			for _, release := range []bool{false, true} {
				checkQueueUpdate(t, state, QueueCommand{Owner: id, Release: release})
			}
		}
	}
	formal.Reject(t, "Queue", "releaseUnknown", "Exclusive")
	formal.Reject(t, "Queue", "forgetOwner", "Quarantine")
	formal.Reject(t, "Queue", "lateRelease", "Quarantine")
	formal.Reject(t, "Queue", "reuseEmpty", "SafeRetry")
	formal.Reject(t, "Queue", "none", "NoHandoff")
}

// Read the saved execution through the actual recovery path. Capture the
// outgoing queue command and simulate loss of its acknowledgement.
type queueProbe struct {
	archiveQueryClient
	commands []QueueCommand
}

func (*queueProbe) ExecuteWorkflow(context.Context, client.StartWorkflowOptions, any, ...any) (client.WorkflowRun, error) {
	return nil, nil
}

func (p *queueProbe) UpdateWorkflow(_ context.Context, opts client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error) {
	if len(opts.Args) != 1 {
		return nil, task.ErrInvalid
	}
	cmd, ok := opts.Args[0].(QueueCommand)
	if !ok || opts.UpdateName != "reserve" {
		return nil, task.ErrInvalid
	}
	p.commands = append(p.commands, cmd)
	return nil, task.ErrUnavailable
}

func checkRelease(t *testing.T, r task.Record, want bool) {
	t.Helper()
	probe := &queueProbe{}
	probe.state = &State{Executions: map[string]task.Record{r.ID: r}}
	store := NewClient(probe, Config{Namespace: r.Namespace})
	ctx := WithTask(t.Context(), r.Namespace, "parent")
	_, err := store.Get(ctx, r.Namespace, r.ID)
	if !want {
		if err != nil || len(probe.commands) != 0 {
			t.Fatalf("unexpected queue update during %s, error %v", r.State, err)
		}
		return
	}
	if !errors.Is(err, task.ErrUnavailable) || len(probe.commands) != 1 ||
		!probe.commands[0].Release || probe.commands[0].Owner != r.Namespace+"/"+r.ID {
		t.Fatalf("recovery failed to reconcile the exact owner, error %v", err)
	}
}

// Exercise the registered handler on the last update before Continue-As-New.
// Inspect the actual payload the successor would receive, including tombstones.
func checkQueueUpdate(t *testing.T, state reservation, cmd QueueCommand) {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterWorkflowWithOptions(QueueWorkflow, workflow.RegisterOptions{Name: QueueWorkflowName})
	in := QueueState{Changes: 199, Owner: state.Owner, Retired: map[string]bool{"a": state.RetiredA, "b": state.RetiredB}}
	grant := state.GrantA
	if cmd.Owner == "b" {
		grant = state.GrantB
	}
	wantOwner := state.Owner
	if cmd.Release {
		if cmd.Owner == state.Owner {
			wantOwner = ""
		}
	} else if grant {
		wantOwner = cmd.Owner
	}
	var completed bool
	env.RegisterDelayedCallback(func() {
		env.UpdateWorkflow("reserve", "test", &testsuite.TestUpdateCallback{
			OnAccept: func() {},
			OnReject: func(err error) { t.Errorf("rejected update: %v", err) },
			OnComplete: func(result any, err error) {
				completed = true
				if err != nil || result != (cmd.Release || grant) {
					t.Errorf("state %+v command %+v: unexpected result %v, %v", state, cmd, result, err)
				}
			},
		}, cmd)
	}, time.Second)
	env.ExecuteWorkflow(QueueWorkflowName, in)
	var rollover *workflow.ContinueAsNewError
	if !completed || !errors.As(env.GetWorkflowError(), &rollover) {
		t.Fatalf("missing rollover: %v", env.GetWorkflowError())
	}
	var out QueueState
	if err := converter.GetDefaultDataConverter().FromPayloads(rollover.Input, &out); err != nil {
		t.Fatal(err)
	}
	wantA := state.RetiredA || cmd.Release && cmd.Owner == "a"
	wantB := state.RetiredB || cmd.Release && cmd.Owner == "b"
	if out.Owner != wantOwner || out.Changes != 0 || out.Retired["a"] != wantA || out.Retired["b"] != wantB {
		t.Fatalf("state %+v command %+v: unexpected rollover %+v", state, cmd, out)
	}
}

// Projection forgets provider state. A ledger edge is legal if any reachable
// model step justifies it. The adapter must independently prove non-dispatch.
func TestFormalDelivery(t *testing.T) {
	type ledger struct {
		Intents, Proofs int64
		Confirmed       bool
	}
	type edge struct{ Before, After ledger }
	edges := formal.Check[edge](t, "Delivery", "INVARIANTS TypeOK NoDuplicatePost NoDuplicateAcceptance Evidence Balance\nPROPERTY EventuallyConfirmed")
	record := func(l ledger) workflowgraph.Record {
		d := workflowgraph.Delivery{
			ID: "delivery", Attempted: l.Intents > 0, Dispatches: l.Intents,
			NotDispatched: l.Proofs, Confirmed: l.Confirmed,
		}
		if d.Attempted {
			d.RecipientExecutionID = "execution"
		}
		return workflowgraph.Record{
			Deliveries: []workflowgraph.Delivery{d},
		}
	}
	records := make(map[ledger]workflowgraph.Record)
	for pair := range edges {
		for _, l := range []ledger{pair.Before, pair.After} {
			records[l] = record(l)
		}
	}
	if len(records) != 10 {
		t.Fatalf("expected ten ledger combinations, got %d", len(records))
	}
	for from, before := range records {
		// A blind retry can lead to a ledger (e.g. 2 intents and 0 proofs)
		// that TLC never reaches. Challenge Go with those writes too.
		for intents := range int64(4) {
			for proofs := range int64(4) {
				to := ledger{Intents: intents, Proofs: proofs, Confirmed: from.Confirmed}
				if _, reachable := records[to]; !reachable && preservesWorkflowGraph(before, record(to)) {
					t.Errorf("%+v -> %+v: Go allowed unreachable counters", from, to)
				}
			}
		}
		for to, after := range records {
			want := from == to || edges[edge{from, to}]
			if got := preservesWorkflowGraph(before, after); got != want {
				t.Errorf("%+v -> %+v: allowed %t, model wants %t", from, to, got, want)
			}
		}
	}
	formal.Reject(t, "Delivery", "blind", "NoDuplicateAcceptance")
	formal.Reject(t, "Delivery", "falseProof", "NoDuplicateAcceptance")
	formal.Reject(t, "Delivery", "none", "NeverRecovered")
	formal.RejectProgress(t, "Delivery", "silent", "EventuallyConfirmed")
}

func TestFormalAuthority(t *testing.T) {
	type authority struct {
		Active                                             int64
		Desired                                            string
		Revoked, Expired, Cleanup, Terminal, First, Second bool
	}
	rows := formal.Check[authority](t, "Authority", "INVARIANTS OneAttempt Fenced Export")
	if len(rows) != 96 {
		t.Fatalf("expected 96 authority combinations, got %d", len(rows))
	}
	now := time.Unix(100, 0)
	for row := range rows {
		d := durable.Task{State: durable.Running, DesiredState: row.Desired, Deadline: now.Add(time.Hour), CleanupRequested: row.Cleanup}
		if row.Terminal {
			d.State = "completed"
		}
		if row.Expired {
			d.Deadline = now
		}
		// Keep the old generation unrevoked after replacement. A stale record
		// must still fail the active generation check.
		item := durable.WorkItem{ID: "member", ActiveAttempt: row.Active}
		for i, id := range []string{"old", "current"} {
			generation := int64(i + 1)
			if generation <= row.Active {
				item.Attempts = append(item.Attempts, durable.Attempt{Generation: generation, ExecutionID: id, Revoked: generation == row.Active && row.Revoked})
			}
		}
		d.WorkItems = []durable.WorkItem{item}
		s := State{Durable: d}
		for i, id := range []string{"old", "current"} {
			r := task.Record{ID: id, WorkItemID: item.ID, Attempt: int64(i + 1)}
			want := []bool{row.First, row.Second}[i]
			if s.allowed(r, now) != want {
				t.Errorf("%+v: wrong authority for %s", row, id)
			}
			r.ID = "wrong"
			if s.allowed(r, now) {
				t.Errorf("%+v: accepted wrong execution identity", row)
			}
		}
	}
	formal.Reject(t, "Authority", "late", "Fenced")
	formal.Reject(t, "Authority", "stale", "OneAttempt")
}
