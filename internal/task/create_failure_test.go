package task

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

type createFailureError struct{ SessionCreateFailure }

func (e createFailureError) Error() string { return "sensitive downstream diagnostic" }

func (e createFailureError) CreateFailure() (string, int, string, bool) {
	return e.Stage, e.HTTPStatus, e.Category, e.DefinitelyNotCreated
}

type createFailureRuntime struct {
	testRuntime
	finds        int
	session      Session
	beforeCreate func()
}

func (r *createFailureRuntime) Create(context.Context, CreateRequest) (Session, error) {
	r.creates++
	if r.beforeCreate != nil {
		r.beforeCreate()
	}
	return Session{}, r.createErr
}

func (r *createFailureRuntime) Find(context.Context, CreateRequest) (Session, bool, error) {
	r.finds++
	return r.session, r.session.ID != "", nil
}

func openAICreateRecord() Record {
	r := executionRecord()
	r.Workflow.Binding.Provider = "openai"
	r.State = Accepted
	r.SessionID = ""
	r.CreateAttempted = false
	r.ClaimAttempted = false
	r.Claim = Claim{}
	return r
}

func advanceCreateFailure(t *testing.T, engine *Engine, r Record) {
	t.Helper()
	if err := engine.AdvanceTemporal(t.Context(), r.Namespace, r.ID); err != nil {
		t.Fatal(err)
	}
}

func TestDefinitiveCreateFailurePermitsCancellation(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name    string
		failure SessionCreateFailure
		retain  bool
	}{
		{name: "provider rejected model", failure: SessionCreateFailure{Stage: "dispatch", HTTPStatus: 403, Category: "model_access_denied", DefinitelyNotCreated: true}},
		{name: "invalid request", failure: SessionCreateFailure{Stage: "dispatch", HTTPStatus: 400, Category: "invalid_request_agent_tools", DefinitelyNotCreated: true}},
		{name: "preflight inspection retention", failure: SessionCreateFailure{Stage: "prepare_request", Category: "saved_agent_changed", DefinitelyNotCreated: true}, retain: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := openAICreateRecord()
			r.Workflow.InspectionRetention = tt.retain
			failure := tt.failure
			store := &testStore{record: r}
			runtime := &createFailureRuntime{testRuntime: testRuntime{createErr: fmt.Errorf("wrapped: %w", createFailureError{failure})}}
			compute := &testCompute{removed: true}
			engine, err := NewEngine(store, runtime, compute)
			if err != nil {
				t.Fatal(err)
			}
			advanceCreateFailure(t, engine, r)
			if saved := store.record; saved.State != Held || saved.Reason != "session_create_rejected" || !saved.CreateAttempted || saved.CreateFailure == nil || *saved.CreateFailure != failure {
				t.Fatal("original rejection must be saved with the original create intent")
			}
			encoded, err := json.Marshal(store.record)
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(string(encoded), "sensitive downstream diagnostic") {
				t.Fatal("raw provider error was persisted")
			}
			var restored Record
			if err := json.Unmarshal(encoded, &restored); err != nil {
				t.Fatal(err)
			}
			store = &testStore{record: restored}
			engine, err = NewEngine(store, runtime, compute)
			if err != nil {
				t.Fatal(err)
			}
			// No provider access is required to use persisted no-session proof.
			runtime.validationErr = ErrInvalid
			advanceCreateFailure(t, engine, r)
			if store.record.Reason != "session_create_rejected" {
				t.Fatal("later validation replaced the original rejection")
			}
			if _, err := engine.RequestStop(t.Context(), r.Namespace, r.ID); err != nil {
				t.Fatal(err)
			}
			advanceCreateFailure(t, engine, r)
			if saved := store.record; saved.State != Closed || saved.ResourcesRetained || !saved.CreateAttempted || saved.CreateFailure == nil || *saved.CreateFailure != failure {
				t.Fatal("cancellation did not close the rejected execution and retain its evidence")
			}
			if runtime.creates != 1 || runtime.finds != 0 || runtime.closes != 0 || runtime.stops != 0 || runtime.claims != 0 {
				t.Fatal("cancellation attempted provider work despite definitive absence")
			}
			if !tt.retain && compute.deletes != 1 {
				t.Fatal("definitive absence prevented independent sandbox cleanup")
			}
		})
	}
}

func TestAmbiguousCreateFailureStillRequiresCleanupIdentity(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		failure   SessionCreateFailure
		err       error
		restarted bool
	}{
		{name: "transport", failure: SessionCreateFailure{Stage: "dispatch", Category: "transport_error"}},
		{name: "invalid success", failure: SessionCreateFailure{Stage: "verify_response", HTTPStatus: 200, Category: "ownership_unverified"}},
		{name: "HTTP timeout", failure: SessionCreateFailure{Stage: "dispatch", HTTPStatus: 408, Category: "request_timeout"}},
		{name: "server error", failure: SessionCreateFailure{Stage: "dispatch", HTTPStatus: 503, Category: "server_error"}},
		{name: "untyped error", err: ErrInvalid},
		{name: "restart after lost create response", restarted: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := openAICreateRecord()
			if tt.restarted {
				r.CreateAttempted = true
				r.State = Held
				r.Reason = "session_create_outcome_unknown"
			}
			store := &testStore{record: r}
			createErr := tt.err
			if tt.failure != (SessionCreateFailure{}) {
				createErr = createFailureError{tt.failure}
			}
			runtime := &createFailureRuntime{testRuntime: testRuntime{createErr: createErr}}
			engine, err := NewEngine(store, runtime, &testCompute{removed: true})
			if err != nil {
				t.Fatal(err)
			}
			if !tt.restarted {
				advanceCreateFailure(t, engine, r)
				advanceCreateFailure(t, engine, r)
			}
			if store.record.State != Held || store.record.Reason != "session_create_outcome_unknown" {
				t.Fatal("ambiguous create must remain held")
			}
			if tt.failure != (SessionCreateFailure{}) && (store.record.CreateFailure == nil || *store.record.CreateFailure != tt.failure) {
				t.Fatal("ambiguous create lost its original diagnostics")
			}
			if _, err := engine.RequestStop(t.Context(), r.Namespace, r.ID); err != nil {
				t.Fatal(err)
			}
			advanceCreateFailure(t, engine, r)
			if store.record.State != Held || store.record.Reason != "cleanup_session_identity_unknown" || runtime.finds == 0 || runtime.creates > 1 || runtime.closes != 0 {
				t.Fatal("missing session identity was incorrectly treated as safe absence")
			}
			// Independent identity discovery can still settle the ambiguous create.
			runtime.session = Session{ID: "verified-session"}
			advanceCreateFailure(t, engine, r)
			if store.record.State != Closed || store.record.SessionID != runtime.session.ID || runtime.closes != 1 {
				t.Fatal("verified identity did not permit cleanup")
			}
		})
	}
}

func TestCreateFailureRejectsUnsafeDiagnostics(t *testing.T) {
	t.Parallel()
	for _, failure := range []SessionCreateFailure{
		{Stage: "dispatch", Category: "raw credential", HTTPStatus: 400, DefinitelyNotCreated: true},
		{Stage: "raw parameter", Category: "invalid_request", HTTPStatus: 400, DefinitelyNotCreated: true},
		{Stage: "dispatch", Category: "transport_error", DefinitelyNotCreated: true},
		{Stage: "dispatch", Category: "server_error", HTTPStatus: 503, DefinitelyNotCreated: true},
		{Stage: "verify_response", Category: "ownership_unverified", HTTPStatus: 200, DefinitelyNotCreated: true},
	} {
		if diagnostic := createFailure(createFailureError{failure}); diagnostic != nil {
			t.Fatal("unsafe diagnostics accepted as durable proof")
		}
	}
}

type contextCheckedStore struct{ testStore }

func (s *contextCheckedStore) Save(ctx context.Context, r Record, revision int64) (Record, error) {
	if err := ctx.Err(); err != nil {
		return Record{}, err
	}
	return s.testStore.Save(ctx, r, revision)
}

func TestCreateFailurePersistsAfterExecutionContextEnds(t *testing.T) {
	t.Parallel()
	r := openAICreateRecord()
	store := &contextCheckedStore{testStore{record: r}}
	executionCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	failure := SessionCreateFailure{Stage: "dispatch", Category: "context_canceled", DefinitelyNotCreated: true}
	runtime := &createFailureRuntime{testRuntime: testRuntime{createErr: createFailureError{failure}}, beforeCreate: cancel}
	engine, err := NewEngine(store, runtime, &testCompute{})
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.create(executionCtx, t.Context(), &r); err != nil {
		t.Fatal(err)
	}
	if stored := store.record; stored.State != Held || stored.CreateFailure == nil || *stored.CreateFailure != failure || !stored.CreateAttempted {
		t.Fatal("original rejection was lost when the execution context ended")
	}
}
