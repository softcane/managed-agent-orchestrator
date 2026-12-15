package anthropic

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

func TestInspectionInterruptsAndWaitsForGracefulWorkStop(t *testing.T) {
	t.Parallel()
	req := testCreate()
	req.Workflow.InspectionRetention = true
	var interrupted, stopRequested, workerStopped, runEnded, foreignWork atomic.Bool
	client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET " + testSessionPath:
			status := "running"
			if interrupted.Load() {
				status = "idle"
			}
			_, _ = io.WriteString(w, sessionJSON(req, testSession, status))
		case "GET " + testSessionPath + "/events":
			events := []eventResource{{Type: "workflow_run.created", ID: "evt_open", WorkflowRunID: "wrun_open"}}
			if runEnded.Load() {
				events = append(events, eventResource{Type: "workflow_run.status_ended", ID: "evt_ended", WorkflowRunID: "wrun_open"})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"data": events})
		case "POST " + testSessionPath + "/events":
			raw, err := io.ReadAll(r.Body)
			if err != nil || string(raw) != `{"events":[{"type":"user.interrupt"}]}` {
				t.Error("expected standalone interrupt")
			}
			interrupted.Store(true)
			_, _ = io.WriteString(w, `{"data":[{"type":"user.interrupt","id":"sevt_interrupt"}]}`)
		case "GET " + testWorkPath + "/" + testWork:
			state := "active"
			switch {
			case workerStopped.Load():
				state = "stopped"
			case stopRequested.Load():
				state = "stopping"
			}
			sessionID := testSession
			if foreignWork.Load() {
				sessionID = "sesn_foreign"
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": testWork, "type": "work", "environment_id": testEnv, "state": state,
				"data": map[string]string{"type": "session", "id": sessionID},
			})
		case "POST " + testWorkPath + "/" + testWork + "/stop":
			raw, err := io.ReadAll(r.Body)
			if err != nil || string(raw) != `{"force":false}` || !interrupted.Load() || stopRequested.Swap(true) {
				t.Error("expected one graceful stop after native interruption")
			}
			w.WriteHeader(http.StatusOK)
		default:
			t.Errorf("unexpected provider endpoint %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	req.Workflow.Binding.RuntimeScope = client.runtimeScope(testEnv)
	claim := task.Claim{ID: testWork, SessionID: testSession}
	foreignWork.Store(true)
	if err := client.Quiesce(t.Context(), req, testSession, claim); !errors.Is(err, task.ErrUnknown) || interrupted.Load() {
		t.Fatalf("foreign work authorized interruption: %v", err)
	}
	foreignWork.Store(false)
	for range 3 {
		if err := client.Quiesce(t.Context(), req, testSession, claim); !errors.Is(err, task.ErrUnavailable) {
			t.Fatalf("quiesce before worker acknowledgement: %v", err)
		}
	}
	if verified, err := client.VerifyQuiesced(t.Context(), req, testSession, claim); err != nil || verified {
		t.Fatalf("unacknowledged work verified=%v error=%v", verified, err)
	}
	workerStopped.Store(true)
	if verified, err := client.VerifyQuiesced(t.Context(), req, testSession, claim); err != nil || verified {
		t.Fatalf("open workflow run verified=%v error=%v", verified, err)
	}
	runEnded.Store(true)
	if verified, err := client.VerifyQuiesced(t.Context(), req, testSession, claim); err != nil || !verified {
		t.Fatalf("retained execution verified=%v error=%v", verified, err)
	}
}
