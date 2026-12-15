package temporalstate

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/temporalpayload"
	graph "github.com/softcane/managed-agent-orchestrator/internal/workflow"
	"go.temporal.io/sdk/converter"
)

const (
	claimSecretFixture = "synthetic-original-private-work-secret"
	claimFixtureOwner  = "synthetic-activity-owner"
)

func executionClaimFixture(now time.Time) (*State, task.Record) {
	r := queueRecord()
	r.ParentID = "team-fixture"
	r.ExecutionBackend = "temporal"
	r.Revision = 1
	s := New(graph.Record{ID: r.ParentID, Namespace: r.Namespace}, "digest")
	s.Executions[r.ID] = r
	s.Locks[r.ID] = Lock{Owner: claimFixtureOwner, Until: now.Add(time.Minute)}
	o := ownedObservation()
	o.Failure = ""
	o.State = "starting"
	o.SecretPresent = true
	r.ClaimObservation = &o
	r.Claim = task.Claim{ID: o.WorkID, SessionID: o.SessionID, Secret: claimSecretFixture}
	return s, r
}

func claimUpdate(r task.Record) Request {
	secret := executionClaimSecret(r.Claim.Secret)
	r.Claim.Secret = ""
	return Request{Kind: "execution", Owner: claimFixtureOwner, Revision: r.Revision, Execution: &r, ClaimSecret: secret}
}

func encryptedRoundTrip[T any](t *testing.T, dc converter.DataConverter, original T) T {
	t.Helper()
	payload, err := dc.ToPayload(original)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(payload.Data, []byte(claimSecretFixture)) {
		t.Fatal("Temporal payload carried a cleartext work secret")
	}
	var decoded T
	if err := dc.FromPayload(payload, &decoded); err != nil {
		t.Fatal(err)
	}
	return decoded
}

func TestClaimSecretSurvivesPrivateTransportAndRollover(t *testing.T) {
	t.Parallel()
	dc, err := temporalpayload.New(make([]byte, 32), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	state, r := executionClaimFixture(now)
	request := encryptedRoundTrip(t, dc, claimUpdate(r))
	response, err := state.apply(request, now)
	if err != nil {
		t.Fatal(err)
	}
	if state.Executions[r.ID].Claim.Secret != "" || response.Execution.Claim.Secret != "" {
		t.Fatal("public execution record carried a work secret")
	}
	transported := encryptedRoundTrip(t, dc, response).privateExecution()
	if transported.Claim.Secret != claimSecretFixture {
		t.Fatal("committed claim did not survive private response")
	}
	if strings.Contains(fmt.Sprintf("%v %+v %#v", request, response, *state), claimSecretFixture) {
		t.Fatal("diagnostic formatting exposed the sidecar")
	}
	raw, err := json.Marshal(transported)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte(claimSecretFixture)) {
		t.Fatal("public execution JSON exposed the work secret")
	}

	// Continue-As-New passes the workflow-owned State via the encrypted converter.
	rollover := encryptedRoundTrip(t, dc, clone(*state))
	readback, err := rollover.read(Request{Kind: "execution", ID: r.ID})
	if err != nil {
		t.Fatal(err)
	}
	next := encryptedRoundTrip(t, dc, readback).privateExecution()
	if next.Claim.Secret != claimSecretFixture {
		t.Fatal("restart/rollover lost the original secret")
	}
	next.State = task.Launching
	if _, err := rollover.apply(encryptedRoundTrip(t, dc, claimUpdate(next)), now); err != nil {
		t.Fatal(err)
	}
	admin, err := rollover.read(Request{Kind: "state"})
	if err != nil {
		t.Fatal(err)
	}
	raw, err = json.Marshal(admin)
	if err != nil {
		t.Fatal(err)
	}
	if len(admin.State.ExecutionClaimSecrets) != 0 || bytes.Contains(raw, []byte(claimSecretFixture)) {
		t.Fatal("generic state used for archive included the work secret")
	}

	closed, err := rollover.read(Request{Kind: "execution", ID: r.ID})
	if err != nil {
		t.Fatal(err)
	}
	next = closed.privateExecution()
	next.State = task.Closed
	next.StopRequested = true
	next.Claim.Secret = ""
	if _, err := rollover.apply(encryptedRoundTrip(t, dc, claimUpdate(next)), now); err != nil {
		t.Fatal(err)
	}
	if len(rollover.ExecutionClaimSecrets) != 0 {
		t.Fatal("destructive close retained the work secret in current state")
	}
}

func TestClaimSecretRequiresOriginalProvenanceAndCannotChange(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name   string
		change func(*task.Record)
	}{
		{name: "wrong work", change: func(r *task.Record) { r.Claim.ID = "other_work" }},
		{name: "wrong session", change: func(r *task.Record) { r.Claim.SessionID = "other_session" }},
		{name: "wrong environment", change: func(r *task.Record) { r.ClaimObservation.EnvironmentID = "other_env" }},
		{name: "missing observation", change: func(r *task.Record) { r.ClaimObservation = nil }},
		{name: "observation reported no secret", change: func(r *task.Record) { r.ClaimObservation.SecretPresent = false }},
		{name: "cleanup cannot supply secret", change: func(r *task.Record) { r.StopRequested = true }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			now := time.Now()
			state, r := executionClaimFixture(now)
			tt.change(&r)
			if _, err := state.apply(claimUpdate(r), now); !errors.Is(err, task.ErrInvalid) {
				t.Fatalf("invalid provenance returned %v", err)
			}
			if len(state.ExecutionClaimSecrets) != 0 {
				t.Fatal("rejected claim stored a work secret")
			}
		})
	}

	now := time.Now()
	state, r := executionClaimFixture(now)
	response, err := state.apply(claimUpdate(r), now)
	if err != nil {
		t.Fatal(err)
	}
	next := response.privateExecution()
	next.State = task.Launching
	for _, unsafe := range []string{"", "replacement-secret"} {
		next.Claim.Secret = unsafe
		if _, err := state.apply(claimUpdate(next), now); !errors.Is(err, task.ErrInvalid) {
			t.Fatalf("changed secret returned %v", err)
		}
	}
	if state.ExecutionClaimSecrets[r.ID] != executionClaimSecret(claimSecretFixture) {
		t.Fatal("rejected update overwrote the original secret")
	}
}

func TestClientDoesNotDispatchMissingWorkSecret(t *testing.T) {
	t.Parallel()
	dc, err := temporalpayload.New(make([]byte, 32), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	state, r := executionClaimFixture(now)
	r.Claim.Secret = ""
	// Historical wire updates lacked the sidecar. They must still replay so
	// the recorded native work can be cleaned up without another claim.
	replayed, err := state.apply(claimUpdate(r), now)
	if err != nil {
		t.Fatal(err)
	}
	r = replayed.privateExecution()
	stub := &archiveQueryClient{state: state}
	store := NewClient(stub, Config{Namespace: r.Namespace, DataConverter: dc})
	ctx := WithTask(t.Context(), r.Namespace, r.ParentID)
	for _, next := range []task.State{task.Claiming, task.Launching, task.Running} {
		r.State = next
		if _, err := store.Save(ctx, r, r.Revision); !errors.Is(err, task.ErrUnknown) {
			t.Fatalf("state %s with missing secret returned %v", next, err)
		}
	}
	if len(stub.queries) != 3 || len(state.ExecutionClaimSecrets) != 0 {
		t.Fatal("missing secret caused a mutation or retry")
	}
}
