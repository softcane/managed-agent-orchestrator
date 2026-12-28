package task

import (
	"context"
	"errors"
	"testing"
	"time"
)

type testStore struct {
	record Record
}

func (s *testStore) Create(_ context.Context, r Record) (Record, error) {
	s.record = r
	return r, nil
}
func (s *testStore) Get(context.Context, string, string) (Record, error) { return s.record, nil }
func (s *testStore) Save(_ context.Context, r Record, revision int64) (Record, error) {
	if revision != s.record.Revision {
		return Record{}, ErrConflict
	}
	r.Revision++
	s.record = r
	return r, nil
}
func (*testStore) TryLock(context.Context, string) (func() error, bool, error) {
	return func() error { return nil }, true, nil
}

type testRuntime struct {
	validationErr                            error
	closeErr                                 error
	createErr                                error
	claimErr                                 error
	observation                              Observation
	creates, claims, closes, stops, verifies int
}

func (r *testRuntime) ValidateBinding(Binding) error { return r.validationErr }
func (r *testRuntime) Verify(_ context.Context, b Binding) (Binding, error) {
	r.verifies++
	b.AgentVersion = 1
	return b, nil
}
func (r *testRuntime) Create(context.Context, CreateRequest) (Session, error) {
	r.creates++
	return Session{ID: "session"}, r.createErr
}
func (*testRuntime) Find(context.Context, CreateRequest) (Session, bool, error) {
	return Session{}, false, nil
}
func (r *testRuntime) ObserveClaim(context.Context, Binding) (Claim, bool, PollObservation, error) {
	r.claims++
	if r.claimErr != nil {
		return Claim{}, false, PollObservation{}, r.claimErr
	}
	return Claim{}, false, PollObservation{Received: true, HTTPStatus: 200, Failure: "empty"}, nil
}
func (*testRuntime) Acknowledge(context.Context, Binding, Claim) error { return nil }
func (r *testRuntime) StopWork(context.Context, Binding, Claim) error  { r.stops++; return nil }
func (r *testRuntime) Observe(context.Context, CreateRequest, string, Claim) (Observation, error) {
	return r.observation, nil
}
func (r *testRuntime) Close(context.Context, CreateRequest, string) error {
	r.closes++
	return r.closeErr
}

type testCompute struct {
	deletes   int
	deleteErr error
	removed   bool
}

func (*testCompute) Ensure(context.Context, Record) (SandboxObservation, error) {
	return SandboxObservation{}, nil
}
func (c *testCompute) Delete(context.Context, Record) (bool, error) {
	c.deletes++
	return c.removed, c.deleteErr
}

func executionRecord() Record {
	return Record{
		ID: "task-example", Namespace: "research", Revision: 1, State: Running, ExecutionBackend: "temporal",
		Deadline: time.Now().Add(time.Hour), SessionID: "session", CreateAttempted: true,
		ClaimAttempted: true, Claim: Claim{ID: "work", SessionID: "session", Secret: "fixture"},
		Workflow: Workflow{Binding: Binding{Provider: "anthropic", Mode: OrchestratorManaged, Account: "test"}},
	}
}

func step(t *testing.T, store *testStore, runtime *testRuntime, compute *testCompute) {
	t.Helper()
	engine, err := NewEngine(store, runtime, compute)
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.AdvanceTemporal(t.Context(), store.record.Namespace, store.record.ID); err != nil {
		t.Fatal(err)
	}
}

func TestStopAttemptsIndependentCleanup(t *testing.T) {
	store := &testStore{record: executionRecord()}
	store.record.StopRequested = true
	runtime := &testRuntime{closeErr: ErrUnavailable}
	compute := &testCompute{removed: true}
	step(t, store, runtime, compute)
	if runtime.closes != 1 || runtime.stops != 1 || compute.deletes != 1 || store.record.State != Stopping {
		t.Fatalf("cleanup calls session=%d work=%d compute=%d state=%s", runtime.closes, runtime.stops, compute.deletes, store.record.State)
	}
}

func TestStopAfterAccountChange(t *testing.T) {
	for _, started := range []bool{false, true} {
		t.Run(map[bool]string{false: "unstarted closes", true: "started holds"}[started], func(t *testing.T) {
			record := executionRecord()
			record.StopRequested = true
			if !started {
				record.CreateAttempted = false
				record.ClaimAttempted = false
				record.SessionID = ""
				record.Claim = Claim{}
			}
			store := &testStore{record: record}
			runtime := &testRuntime{validationErr: ErrInvalid}
			compute := &testCompute{removed: true}
			step(t, store, runtime, compute)
			want := Closed
			if started {
				want = Held
			}
			if store.record.State != want || runtime.closes != 0 || runtime.stops != 0 || compute.deletes != 1 {
				t.Fatalf("state=%s want=%s; session=%d work=%d compute=%d", store.record.State, want, runtime.closes, runtime.stops, compute.deletes)
			}
		})
	}
}

func TestCleanupPreservesUncertaintyReason(t *testing.T) {
	store := &testStore{record: executionRecord()}
	store.record.StopRequested = true
	runtime := &testRuntime{validationErr: ErrInvalid}
	compute := &testCompute{deleteErr: ErrUnavailable}
	step(t, store, runtime, compute)
	if store.record.State != Held || store.record.Reason != "runtime_account_changed" {
		t.Fatalf("state=%s reason=%s", store.record.State, store.record.Reason)
	}
}

func TestUncertainOperationsAreNotRepeated(t *testing.T) {
	for _, phase := range []State{Accepted, Claiming} {
		t.Run(string(phase), func(t *testing.T) {
			store := &testStore{record: executionRecord()}
			store.record.State = phase
			store.record.ClaimAttempted = false
			store.record.Claim = Claim{}
			if phase == Accepted {
				store.record.CreateAttempted = false
				store.record.SessionID = ""
			}
			runtime := &testRuntime{createErr: ErrUnknown, claimErr: ErrUnknown}
			compute := &testCompute{}
			for range 4 {
				step(t, store, runtime, compute)
			}
			if store.record.State != Held || runtime.creates+runtime.claims != 1 {
				t.Fatal("uncertain mutation repeated or not held")
			}
		})
	}
}

type inspectionRuntime struct {
	*testRuntime
	claim            Claim
	found            bool
	inspectErr       error
	inspections      int
	acknowledgements int
	store            *testStore
	beforeClose      func()
	closedSession    string
}

func (r *inspectionRuntime) FindClaim(context.Context, Binding, string) (Claim, bool, error) {
	r.inspections++
	return r.claim, r.found, r.inspectErr
}
func (r *inspectionRuntime) Acknowledge(context.Context, Binding, Claim) error {
	r.acknowledgements++
	return nil
}
func (r *inspectionRuntime) Close(ctx context.Context, request CreateRequest, sessionID string) error {
	r.closedSession = sessionID
	if r.beforeClose != nil {
		r.beforeClose()
	}
	return r.testRuntime.Close(ctx, request, sessionID)
}

func TestCleanupRecoversOnlyVerifiedClaimIdentityWithoutSecret(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name     string
		claim    Claim
		observed *PollObservation
		found    bool
		err      error
		closed   bool
	}{
		{name: "unique matching identity", claim: Claim{ID: "recovered-work", SessionID: "session"}, found: true, closed: true},
		{name: "inspection cannot supply execution secret", claim: Claim{ID: "recovered-work", SessionID: "session", Secret: "must-not-be-used"}, found: true, closed: true},
		{name: "absent listing is not safe absence"},
		{name: "ambiguous duplicate matches", err: ErrUnknown},
		{name: "mismatched session", claim: Claim{ID: "other-work", SessionID: "unrelated-session"}, found: true},
		{name: "empty work identity", claim: Claim{SessionID: "session"}, found: true},
		{name: "unavailable inspection", err: errors.New("sensitive downstream diagnostic")},
		{name: "inspection cannot substitute work for the same session", claim: Claim{ID: "different-work", SessionID: "session"}, found: true, observed: &PollObservation{Received: true, HTTPStatus: 200, WorkID: "original-work", SessionID: "session", EnvironmentID: "env", State: "active", Failure: "already_acknowledged"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			record := executionRecord()
			record.ExecutionBackend = "temporal"
			record.Claim = Claim{}
			record.Workflow.Binding.EnvironmentID = "env"
			record.ClaimObservation = test.observed
			record.StopRequested = true
			store := &testStore{record: record}
			runtime := &inspectionRuntime{testRuntime: &testRuntime{}, claim: test.claim, found: test.found, inspectErr: test.err, store: store}
			runtime.beforeClose = func() {
				if runtime.inspections != 1 {
					t.Fatal("known session deletion preceded best-effort claim inspection")
				}
				if test.closed && (store.record.Claim.ID != "recovered-work" || store.record.Claim.SessionID != "session" || store.record.Claim.Secret != "") {
					t.Fatal("verified cleanup work identity was not durable before deletion")
				}
			}
			compute := &testCompute{removed: true}
			engine, err := NewEngine(store, runtime, compute)
			if err != nil {
				t.Fatal(err)
			}
			if err := engine.AdvanceTemporal(t.Context(), record.Namespace, record.ID); err != nil {
				t.Fatal(err)
			}
			if runtime.inspections != 1 || runtime.claims != 0 || runtime.acknowledgements != 0 || runtime.creates != 0 {
				t.Fatal("cleanup inspection repeated or resumed a mutating provider operation")
			}
			if test.closed {
				if store.record.State != Closed || runtime.closes != 1 || runtime.stops != 1 || store.record.Claim.Secret != "" {
					t.Fatal("verified work identity did not permit secretless cleanup")
				}
			} else {
				if store.record.State != Held || store.record.Reason != "cleanup_work_identity_unknown" || runtime.closes != 1 || runtime.stops != 0 {
					t.Fatal("uncertain work did not remain held while the known session was stopped")
				}
			}
			if compute.deletes != 1 {
				t.Fatal("work inspection hold prevented independent owned compute cleanup")
			}
			if runtime.closedSession != record.SessionID {
				t.Fatal("cleanup closed an unverified session identity")
			}
		})
	}
}

func TestClaimInspectionNeverResumesNormalExecution(t *testing.T) {
	t.Parallel()
	record := executionRecord()
	record.ExecutionBackend = "temporal"
	record.Claim = Claim{}
	record.State = Claiming
	runtime := &inspectionRuntime{testRuntime: &testRuntime{}, claim: Claim{ID: "found-work", SessionID: record.SessionID}, found: true}
	store := &testStore{record: record}
	engine, err := NewEngine(store, runtime, &testCompute{})
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.AdvanceTemporal(t.Context(), record.Namespace, record.ID); err != nil {
		t.Fatal(err)
	}
	if store.record.State != Held || runtime.inspections != 0 || runtime.claims != 0 || runtime.acknowledgements != 0 || store.record.Claim.ID != "" {
		t.Fatal("cleanup-only inspection was used to resume an uncertain work claim")
	}
}

func TestCleanupWithoutClaimInspectionStillStopsKnownSession(t *testing.T) {
	t.Parallel()
	record := executionRecord()
	record.Claim = Claim{}
	record.StopRequested = true
	store := &testStore{record: record}
	runtime := &testRuntime{}
	compute := &testCompute{removed: true}
	step(t, store, runtime, compute)
	if store.record.State != Held || store.record.Reason != "cleanup_work_identity_unknown" || runtime.closes != 1 || runtime.stops != 0 || runtime.claims != 0 || compute.deletes != 1 {
		t.Fatal("unsupported work inspection prevented known-session cleanup or retried an unknown claim")
	}
}

type observedClaimRuntime struct {
	*testRuntime
	observation   PollObservation
	claim         Claim
	found         bool
	err           error
	observedPolls int
}

func (r *observedClaimRuntime) ObserveClaim(context.Context, Binding) (Claim, bool, PollObservation, error) {
	r.observedPolls++
	return r.claim, r.found, r.observation, r.err
}

type observedClaimStore struct {
	*testStore
	history []Record
}

func (s *observedClaimStore) Save(ctx context.Context, r Record, expected int64) (Record, error) {
	saved, err := s.testStore.Save(ctx, r, expected)
	if err == nil {
		s.history = append(s.history, saved)
	}
	return saved, err
}

func TestPollEvidenceSurvivesRejectedResponseWithoutGrantingClaimAuthority(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name        string
		observation PollObservation
		claim       Claim
		found       bool
		err         error
		reason      string
	}{
		{name: "retired work response", observation: PollObservation{Received: true, WorkID: "prior-work", SessionID: "prior-session", EnvironmentID: "environment", State: "stopped", Acknowledged: true, Failure: "unexpected_state", HTTPStatus: 200}, claim: Claim{ID: "prior-work", SessionID: "prior-session", Secret: "must-not-persist"}, found: true, err: ErrUnknown, reason: "work_claim_outcome_unknown"},
		{name: "HTTP error", observation: PollObservation{Failure: "http_error", HTTPStatus: 401}, err: errors.New("raw private provider diagnostic"), reason: "work_claim_outcome_unknown"},
		{name: "foreign accepted candidate", observation: PollObservation{Received: true, WorkID: "foreign-work", SessionID: "foreign-session", EnvironmentID: "environment", State: "queued", SecretPresent: true, HTTPStatus: 200}, claim: Claim{ID: "foreign-work", SessionID: "foreign-session", Secret: "must-not-persist"}, found: true, reason: "unexpected_queued_session"},
		{name: "matching session with wrong environment", observation: PollObservation{Received: true, WorkID: "work", SessionID: "session", EnvironmentID: "foreign", State: "queued", HTTPStatus: 200, SecretPresent: true}, claim: Claim{ID: "work", SessionID: "session", Secret: "fixture"}, found: true, reason: "work_claim_outcome_unknown"},
		{name: "nonempty observation cannot mean empty queue", observation: PollObservation{Received: true, WorkID: "work", SessionID: "session", State: "queued", HTTPStatus: 200}, reason: "work_claim_outcome_unknown"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			record := executionRecord()
			record.State = Claiming
			record.ClaimAttempted = false
			record.Claim = Claim{}
			store := &observedClaimStore{testStore: &testStore{record: record}}
			runtime := &observedClaimRuntime{testRuntime: &testRuntime{}, observation: test.observation, claim: test.claim, found: test.found, err: test.err}
			engine, err := NewEngine(store, runtime, &testCompute{})
			if err != nil {
				t.Fatal(err)
			}
			if err := engine.AdvanceTemporal(t.Context(), record.Namespace, record.ID); err != nil {
				t.Fatal(err)
			}
			saved := store.record
			if saved.ClaimObservation == nil || *saved.ClaimObservation != test.observation || saved.Claim != (Claim{}) || saved.State != Held || saved.Reason != test.reason {
				t.Fatal("rejected poll evidence was discarded or became authoritative claim state")
			}
			if len(store.history) < 3 || store.history[1].State != Claiming || store.history[1].ClaimObservation == nil {
				t.Fatal("poll evidence was not durable before classification")
			}
			for range 3 {
				if err := engine.AdvanceTemporal(t.Context(), record.Namespace, record.ID); err != nil {
					t.Fatal(err)
				}
			}
			if runtime.observedPolls != 1 || runtime.claims != 0 || runtime.stops != 0 || store.record.ClaimAcknowledged || store.record.ComputeAttempted {
				t.Fatal("rejected observation authorized a retry, work stop, or launch")
			}
		})
	}
}

func TestMissingPollObservationNeverAuthorizesWorkOrAnotherPoll(t *testing.T) {
	for _, found := range []bool{false, true} {
		record := executionRecord()
		record.State, record.ClaimAttempted, record.Claim = Claiming, false, Claim{}
		store := &testStore{record: record}
		runtime := &observedClaimRuntime{testRuntime: &testRuntime{}, found: found}
		if found {
			runtime.claim = Claim{ID: "work", SessionID: record.SessionID, Secret: "fixture"}
		}
		engine, err := NewEngine(store, runtime, &testCompute{})
		if err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if err := engine.AdvanceTemporal(t.Context(), record.Namespace, record.ID); err != nil {
				t.Fatal(err)
			}
		}
		if runtime.observedPolls != 1 || store.record.State != Held || store.record.Claim != (Claim{}) || !store.record.ClaimAttempted || len(store.record.ClaimPollHistory) != 0 {
			t.Fatalf("missing evidence authorized a claim or retry (found=%t)", found)
		}
	}
}

func TestAcceptedPollEvidencePreservesClaimButEmptyQueueCanWait(t *testing.T) {
	t.Parallel()
	for _, found := range []bool{false, true} {
		t.Run(map[bool]string{false: "empty queue", true: "accepted owned claim"}[found], func(t *testing.T) {
			t.Parallel()
			record := executionRecord()
			record.State = Claiming
			record.ClaimAttempted = false
			record.Claim = Claim{}
			record.Workflow.Binding.EnvironmentID = "environment"
			store := &testStore{record: record}
			runtime := &observedClaimRuntime{testRuntime: &testRuntime{}, found: found, observation: PollObservation{Received: true, HTTPStatus: 204, Failure: "empty"}}
			if found {
				runtime.claim = Claim{ID: "work", SessionID: "session", Secret: "fixture-opaque-secret"}
				runtime.observation = PollObservation{Received: true, WorkID: "work", SessionID: "session", EnvironmentID: "environment", State: "queued", SecretPresent: true, HTTPStatus: 200}
			}
			engine, err := NewEngine(store, runtime, &testCompute{})
			if err != nil {
				t.Fatal(err)
			}
			if err := engine.AdvanceTemporal(t.Context(), record.Namespace, record.ID); err != nil {
				t.Fatal(err)
			}
			if found {
				if store.record.State != Launching || store.record.Claim != runtime.claim || store.record.ClaimObservation == nil || *store.record.ClaimObservation != runtime.observation {
					t.Fatal("accepted claim and safe evidence were not preserved together")
				}
			} else {
				if store.record.ClaimAttempted || store.record.ClaimObservation != nil || store.record.State != Claiming || len(store.record.ClaimPollHistory) != 1 || !store.record.ClaimPollHistory[0].ConfirmsEmptyQueue() {
					t.Fatal("definitive empty queue created uncertain evidence")
				}
				if err := engine.AdvanceTemporal(t.Context(), record.Namespace, record.ID); err != nil {
					t.Fatal(err)
				}
				if runtime.observedPolls != 2 || len(store.record.ClaimPollHistory) != 2 {
					t.Fatal("definitive empty queue could not be observed again")
				}
			}
		})
	}
}

type interruptedClaimClassificationStore struct {
	*testStore
	failOnce bool
}

func (s *interruptedClaimClassificationStore) Save(ctx context.Context, r Record, expected int64) (Record, error) {
	if s.failOnce && r.State == Launching {
		s.failOnce = false
		return Record{}, ErrUnavailable
	}
	return s.testStore.Save(ctx, r, expected)
}

func TestAcceptedClaimCommitRecoversPhaseWithoutAnotherPoll(t *testing.T) {
	t.Parallel()
	record := executionRecord()
	record.State = Claiming
	record.ClaimAttempted = false
	record.Claim = Claim{}
	record.Workflow.Binding.EnvironmentID = "environment"
	store := &interruptedClaimClassificationStore{testStore: &testStore{record: record}, failOnce: true}
	runtime := &observedClaimRuntime{testRuntime: &testRuntime{}, found: true, claim: Claim{ID: "work", SessionID: "session", Secret: "fixture-opaque-secret"}, observation: PollObservation{Received: true, WorkID: "work", SessionID: "session", EnvironmentID: "environment", State: "queued", SecretPresent: true, HTTPStatus: 200}}
	engine, err := NewEngine(store, runtime, &testCompute{})
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.AdvanceTemporal(t.Context(), record.Namespace, record.ID); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("classification interruption not injected: %v", err)
	}
	if store.record.State != Claiming || store.record.Claim != runtime.claim || store.record.ClaimObservation == nil {
		t.Fatal("accepted claim was not durable before phase classification")
	}
	if err := engine.AdvanceTemporal(t.Context(), record.Namespace, record.ID); err != nil {
		t.Fatal(err)
	}
	if store.record.State != Launching || runtime.observedPolls != 1 || runtime.claims != 0 || store.record.ClaimAcknowledged || store.record.ComputeAttempted {
		t.Fatal("accepted claim recovery repeated the poll or performed launch before saving its phase")
	}
}

func TestEmptyPollReceiptAndIntentResetCommitTogether(t *testing.T) {
	t.Parallel()
	record := executionRecord()
	record.State = Claiming
	record.ClaimAttempted = false
	record.Claim = Claim{}
	store := &observedClaimStore{testStore: &testStore{record: record}}
	runtime := &observedClaimRuntime{testRuntime: &testRuntime{}, observation: PollObservation{Received: true, HTTPStatus: 204, Failure: "empty"}}
	engine, err := NewEngine(store, runtime, &testCompute{})
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.AdvanceTemporal(t.Context(), record.Namespace, record.ID); err != nil {
		t.Fatal(err)
	}
	if len(store.history) != 2 || !store.history[0].ClaimAttempted || len(store.history[0].ClaimPollHistory) != 0 || store.history[1].ClaimAttempted || len(store.history[1].ClaimPollHistory) != 1 || store.history[1].ClaimObservation != nil {
		t.Fatal("empty receipt was not committed atomically with its poll-intent reset")
	}
	runtime.observation = PollObservation{Failure: "transport_error"}
	runtime.err = ErrUnknown
	if err := engine.AdvanceTemporal(t.Context(), record.Namespace, record.ID); err != nil {
		t.Fatal(err)
	}
	if !store.record.ClaimAttempted || len(store.record.ClaimPollHistory) != 1 || store.record.State != Held || store.record.ClaimObservation == nil {
		t.Fatal("an old empty receipt cleared a newer ambiguous poll")
	}
	if err := engine.AdvanceTemporal(t.Context(), record.Namespace, record.ID); err != nil {
		t.Fatal(err)
	}
	if runtime.observedPolls != 2 {
		t.Fatal("new ambiguous poll was blindly repeated")
	}
}

func TestObserverCannotResetIntentWithoutExplicitEmptyReceipt(t *testing.T) {
	t.Parallel()
	record := executionRecord()
	record.State = Claiming
	record.ClaimAttempted = false
	record.Claim = Claim{}
	store := &testStore{record: record}
	runtime := &observedClaimRuntime{testRuntime: &testRuntime{}}
	engine, err := NewEngine(store, runtime, &testCompute{})
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.AdvanceTemporal(t.Context(), record.Namespace, record.ID); err != nil {
		t.Fatal(err)
	}
	if store.record.State != Held || !store.record.ClaimAttempted || len(store.record.ClaimPollHistory) != 0 {
		t.Fatal("missing explicit receipt reset a poll intent")
	}
}

type retiredProofStore struct {
	*testStore
	owned    bool
	proofErr error
	proofs   int
}

func (s *retiredProofStore) RetiredClaimOwner(context.Context, Record, PollObservation) (bool, error) {
	s.proofs++
	return s.owned, s.proofErr
}

type retiredClaimRuntime struct {
	*observedClaimRuntime
	allowed       bool
	verified      bool
	verifyErr     error
	verifications int
	checked       Claim
}

func (r *retiredClaimRuntime) KnownRetiredClaim(Binding, PollObservation) bool { return r.allowed }
func (r *retiredClaimRuntime) VerifyRetiredClaim(_ context.Context, _ Binding, claim Claim) (bool, error) {
	r.verifications++
	r.checked = claim
	return r.verified, r.verifyErr
}

func retiredResponse() PollObservation {
	return PollObservation{Received: true, WorkID: "prior-work", SessionID: "prior-session", EnvironmentID: "environment", State: "stopped", Acknowledged: true, Failure: "unexpected_state", HTTPStatus: 200}
}

func TestProvenRetiredResponseAllowsDistinctNextPollWithBothReceipts(t *testing.T) {
	t.Parallel()
	for _, operatorPolicy := range []bool{false, true} {
		t.Run(map[bool]string{false: "closed owned predecessor", true: "explicit operator identity"}[operatorPolicy], func(t *testing.T) {
			t.Parallel()
			record := executionRecord()
			record.State = Claiming
			record.ClaimAttempted = false
			record.Claim = Claim{}
			record.Workflow.Binding.EnvironmentID = "environment"
			original := retiredResponse()
			store := &retiredProofStore{testStore: &testStore{record: record}, owned: !operatorPolicy}
			runtime := &retiredClaimRuntime{observedClaimRuntime: &observedClaimRuntime{testRuntime: &testRuntime{}, observation: original, claim: Claim{ID: original.WorkID, SessionID: original.SessionID}, found: true, err: ErrUnknown}, allowed: operatorPolicy, verified: true}
			engine, err := NewEngine(store, runtime, &testCompute{})
			if err != nil {
				t.Fatal(err)
			}
			if err := engine.AdvanceTemporal(t.Context(), record.Namespace, record.ID); err != nil {
				t.Fatal(err)
			}
			if store.record.State != Claiming || store.record.ClaimAttempted || store.record.ClaimObservation != nil || len(store.record.ClaimPollHistory) != 1 || !store.record.ClaimPollHistory[0].Retires(original) {
				t.Fatal("verified retired response did not retain and atomically classify its exact evidence")
			}
			wantDisposition := "closed_predecessor"
			if operatorPolicy {
				wantDisposition = "operator_verified_retired"
			}
			if store.record.ClaimPollHistory[0].Disposition != wantDisposition || runtime.checked != (Claim{ID: original.WorkID, SessionID: original.SessionID}) {
				t.Fatal("retirement used the wrong ownership proof or reused secret bytes")
			}
			runtime.observation = PollObservation{Received: true, HTTPStatus: 204, Failure: "empty"}
			runtime.claim = Claim{}
			runtime.found = false
			runtime.err = nil
			if err := engine.AdvanceTemporal(t.Context(), record.Namespace, record.ID); err != nil {
				t.Fatal(err)
			}
			if len(store.record.ClaimPollHistory) != 2 || !store.record.ClaimPollHistory[1].ConfirmsEmptyQueue() || runtime.observedPolls != 2 || runtime.verifications != 1 || runtime.claims != 0 || runtime.stops != 0 || runtime.closes != 0 || store.record.ClaimAcknowledged || store.record.ComputeAttempted {
				t.Fatal("retirement replayed the old poll or performed an unauthorized native mutation")
			}
		})
	}
}

func TestUnprovenOrAmbiguousResponsesCannotBeRetired(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name      string
		alter     func(*PollObservation)
		owned     bool
		verified  bool
		verifyErr error
		wantReads int
	}{
		{name: "no ownership", verified: true},
		{name: "ambiguous transport", alter: func(o *PollObservation) { *o = PollObservation{Failure: "transport_error"} }, owned: true, verified: true},
		{name: "active foreign work", alter: func(o *PollObservation) { o.State = "active" }, owned: true, verified: true},
		{name: "different environment", alter: func(o *PollObservation) { o.EnvironmentID = "other-environment" }, owned: true, verified: true},
		{name: "current session is not predecessor", alter: func(o *PollObservation) { o.SessionID = "session" }, owned: true, verified: true},
		{name: "invalid work identity", alter: func(o *PollObservation) { o.WorkID = "../work" }, owned: true, verified: true},
		{name: "terminal readback absent", owned: true, wantReads: 2},
		{name: "terminal readback uncertain", owned: true, verifyErr: ErrUnknown, wantReads: 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			record := executionRecord()
			record.State = Claiming
			record.ClaimAttempted = false
			record.Claim = Claim{}
			record.Workflow.Binding.EnvironmentID = "environment"
			observation := retiredResponse()
			if test.alter != nil {
				test.alter(&observation)
			}
			store := &retiredProofStore{testStore: &testStore{record: record}, owned: test.owned}
			runtime := &retiredClaimRuntime{observedClaimRuntime: &observedClaimRuntime{testRuntime: &testRuntime{}, observation: observation, found: true, err: ErrUnknown}, verified: test.verified, verifyErr: test.verifyErr}
			engine, err := NewEngine(store, runtime, &testCompute{})
			if err != nil {
				t.Fatal(err)
			}
			for range 2 {
				if err := engine.AdvanceTemporal(t.Context(), record.Namespace, record.ID); err != nil {
					t.Fatal(err)
				}
			}
			if store.record.State != Held || !store.record.ClaimAttempted || store.record.ClaimObservation == nil || *store.record.ClaimObservation != observation || len(store.record.ClaimPollHistory) != 0 || runtime.observedPolls != 1 || runtime.verifications != test.wantReads {
				t.Fatal("unproven response was discarded, reset, or polled again")
			}
		})
	}
}

type interruptedRetirementStore struct {
	*retiredProofStore
	failOnce bool
}

func (s *interruptedRetirementStore) Save(ctx context.Context, r Record, expected int64) (Record, error) {
	if s.failOnce && !r.ClaimAttempted && len(r.ClaimPollHistory) > 0 && r.ClaimPollHistory[len(r.ClaimPollHistory)-1].ConfirmsRetiredWork() {
		s.failOnce = false
		return Record{}, ErrUnavailable
	}
	return s.retiredProofStore.Save(ctx, r, expected)
}

func TestRetirementRestartReverifiesReadsWithoutRepolling(t *testing.T) {
	t.Parallel()
	record := executionRecord()
	record.State = Claiming
	record.ClaimAttempted = false
	record.Claim = Claim{}
	record.Workflow.Binding.EnvironmentID = "environment"
	observation := retiredResponse()
	store := &interruptedRetirementStore{retiredProofStore: &retiredProofStore{testStore: &testStore{record: record}, owned: true}, failOnce: true}
	runtime := &retiredClaimRuntime{observedClaimRuntime: &observedClaimRuntime{testRuntime: &testRuntime{}, observation: observation, found: true, err: ErrUnknown}, verified: true}
	engine, err := NewEngine(store, runtime, &testCompute{})
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.AdvanceTemporal(t.Context(), record.Namespace, record.ID); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("retirement interruption not injected: %v", err)
	}
	if !store.record.ClaimAttempted || store.record.ClaimObservation == nil || *store.record.ClaimObservation != observation || len(store.record.ClaimPollHistory) != 0 {
		t.Fatal("interruption lost the original response before classified receipt committed")
	}
	restarted, err := NewEngine(store, runtime, &testCompute{})
	if err != nil {
		t.Fatal(err)
	}
	if err := restarted.AdvanceTemporal(t.Context(), record.Namespace, record.ID); err != nil {
		t.Fatal(err)
	}
	if runtime.observedPolls != 1 || runtime.verifications != 2 || len(store.record.ClaimPollHistory) != 1 || !store.record.ClaimPollHistory[0].Retires(observation) || store.record.ClaimAttempted {
		t.Fatal("restart polled before reverifying and committing retirement evidence")
	}
}

func (*testRuntime) Capabilities(b Binding) Capabilities {
	return Capabilities{Queue: b.Provider == "anthropic" && UsesSandbox(b), Cancellation: true, Recovery: true}
}
