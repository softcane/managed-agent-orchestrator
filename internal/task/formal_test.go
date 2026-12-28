//go:build formal

package task

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/test/formal"
)

type sessionProbe struct {
	testRuntime
	store                  *testStore
	visible, missingIntent bool
	lookups                int
}

func (r *sessionProbe) Create(context.Context, CreateRequest) (Session, error) {
	r.creates++
	r.missingIntent = !r.store.record.CreateAttempted
	return Session{}, ErrUnknown
}

func (r *sessionProbe) Find(context.Context, CreateRequest) (Session, bool, error) {
	r.lookups++
	if r.visible {
		return Session{ID: "found"}, true, nil
	}
	return Session{}, false, nil
}

// Replay the durable snapshots that a fresh activity could read. The probe
// exposes only visible evidence, never the provider's hidden existence bit.
func TestFormalSession(t *testing.T) {
	type snapshot struct {
		Phase           string
		Visible, Exists bool
		Calls           int
	}
	rows := formal.Check[snapshot](t, "Session", "INVARIANTS Once Evidence Export\nPROPERTY Resolve")
	if len(rows) != 15 {
		t.Fatalf("expected 15 recovery snapshots, got %d", len(rows))
	}
	for row := range rows {
		for _, provider := range []string{"anthropic", "openai"} {
			record := executionRecord()
			record.Workflow.Binding = Binding{Provider: provider, Mode: ProviderHosted}
			record.SessionID = ""
			record.ClaimAttempted = false
			record.Claim = Claim{}
			record.CreateAttempted = row.Phase != "fresh"
			wantCreates, wantReads := 0, 0
			wantState := Held
			switch row.Phase {
			case "fresh":
				record.State = Accepted
				wantCreates, wantState = 1, Creating
			case "recover", "waiting", "ready":
				record.State = Creating
				wantReads = 1
				if row.Visible {
					wantState = Running
				}
			case "held":
				record.State = Held
				record.Reason = "session_create_outcome_unknown"
			case "running":
				record.State, record.SessionID = Running, "found"
				wantState = Running
			default:
				t.Fatalf("unknown phase %s", row.Phase)
			}
			store := &testStore{record: record}
			runtime := &sessionProbe{store: store, visible: row.Visible}
			engine, err := NewEngine(store, runtime, &testCompute{})
			if err != nil {
				t.Fatal(err)
			}
			if err = engine.AdvanceTemporal(t.Context(), record.Namespace, record.ID); err != nil {
				t.Fatal(err)
			}
			if wantState == Running && !row.Exists {
				t.Fatal("cannot recover an absent session")
			}
			if runtime.missingIntent || runtime.creates != wantCreates || row.Calls+runtime.creates > 1 ||
				runtime.lookups != wantReads || store.record.State != wantState || !store.record.CreateAttempted ||
				(store.record.SessionID == "found") != (wantState == Running) {
				t.Fatalf("%s %+v: creates=%d lookups=%d state=%s", provider, row, runtime.creates, runtime.lookups, store.record.State)
			}
		}
	}
	formal.Reject(t, "Session", "retry", "Once")
	formal.Reject(t, "Session", "none", "NeverFound")
}

type workspaceCase struct {
	Storage                                                       string
	Restarts                                                      int
	Recover                                                       bool
	Preflight, Authorized, LateEdit, Absent, Stop, Retain, Delete bool
}

func TestFormalWorkspace(t *testing.T) {
	rows := formal.Check[workspaceCase](t, "Workspace", "INVARIANTS Pinned Bounded Preserved Confirmed Export\nPROPERTY Progress")
	if len(rows) != 28 {
		t.Fatalf("expected 12 replacement and 16 pause cases, got %d", len(rows))
	}
	for row := range rows {
		if row.Storage != "" {
			checkReplacement(t, row)
		} else {
			checkPause(t, row)
		}
	}
	formal.Reject(t, "Workspace", "foreign", "Pinned")
	formal.Reject(t, "Workspace", "resetBudget", "Bounded")
	formal.Reject(t, "Workspace", "skipGit", "Preserved")
	formal.Reject(t, "Workspace", "earlyClose", "Confirmed")
}

func checkReplacement(t *testing.T, row workspaceCase) {
	t.Helper()
	store := pauseStore()
	store.record.ClaimAcknowledged = true
	store.record.WorkspacePod = &PodIdentity{Name: "pod", UID: "old", WorkspaceUID: "pvc"}
	for i := range row.Restarts {
		store.record.PodRestarts = append(store.record.PodRestarts, FailedPod{Name: "pod", UID: fmt.Sprint(i), WorkspaceUID: "pvc"})
	}
	uid := map[string]string{"same": "pvc", "unknown": "", "other": "other-pvc"}[row.Storage]
	compute := &restartingCompute{store: store}
	compute.observation = SandboxObservation{UID: store.record.SandboxUID, Ready: true, Pod: &PodIdentity{Name: "pod", UID: "new", WorkspaceUID: uid}}
	runtime := &testRuntime{observation: Observation{Connected: true}}
	// Reload between the durable intent and the restart.
	for i := range 2 {
		engine, err := NewEngine(store, runtime, compute)
		if err != nil {
			t.Fatal(err)
		}
		if err := engine.AdvanceTemporal(t.Context(), store.record.Namespace, store.record.ID); err != nil {
			t.Fatal(err)
		}
		if i == 0 && (len(compute.restarted) != 0 || store.record.WorkspacePod.UID != "old") {
			t.Fatal("replacement preceded saved intent")
		}
	}
	expected := row.Restarts
	if row.Recover {
		expected++
	}
	if len(store.record.PodRestarts) != expected || len(compute.restarted) != expected-row.Restarts ||
		(store.record.WorkspacePod.UID == "new") != row.Recover || (store.record.State == Held) == row.Recover {
		t.Fatalf("%+v: wrong replacement decision, state %s", row, store.record.State)
	}
}

func checkPause(t *testing.T, row workspaceCase) {
	t.Helper()
	store := pauseStore()
	runtime := &pauseRuntime{}
	compute := &testCompute{removed: row.Absent}
	engine, err := NewEngine(store, runtime, compute)
	if err != nil {
		t.Fatal(err)
	}
	authorized := false
	authorize := func(context.Context) (int64, error) {
		if authorized && !row.Authorized {
			return 0, ErrConflict
		}
		authorized = true
		return 7, nil
	}
	verify := func(context.Context) error {
		if runtime.closes == 0 && !row.Preflight || runtime.closes > 0 && row.LateEdit {
			return ErrConflict
		}
		return nil
	}
	err = engine.SuspendWorkspace(t.Context(), store.record.Namespace, store.record.ID, authorize, verify)
	if row.Stop && err != nil || !row.Stop && !errors.Is(err, ErrConflict) {
		t.Fatalf("%+v: unexpected pause error %v", row, err)
	}
	if (runtime.closes != 0) != row.Stop || (compute.deletes != 0) != row.Delete ||
		store.record.ResourcesRetained != row.Retain || (store.record.State == Closed) != (row.Retain || row.Delete && row.Absent) {
		t.Fatalf("%+v: state %s, stops=%d deletes=%d retained=%t", row, store.record.State, runtime.closes, compute.deletes, store.record.ResourcesRetained)
	}
}
