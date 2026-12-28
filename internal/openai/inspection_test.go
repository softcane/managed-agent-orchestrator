package openai

import (
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

func TestInspectionCancelsAndVerifiesRetainedSession(t *testing.T) {
	t.Parallel()
	fixture, client := newFixture(t)
	req := fixtureRequest(t, client, task.OrchestratorManaged)
	req.Workflow.InspectionRetention = true
	path := sessionsPath + "/" + fixtureSession
	fixture.expect(
		wireStep{method: http.MethodGet, path: path, body: fixtureSessionResponse(req, "in_progress")},
		wireStep{method: http.MethodGet, path: path + "/turns", body: page[turnResource]{Data: []turnResource{fixtureRootTurn("in_progress")}}},
		wireStep{method: http.MethodPost, path: path + "/events", status: http.StatusAccepted, check: func(r *http.Request) {
			var body struct {
				Events []inputEvent `json:"events"`
			}
			if json.NewDecoder(r.Body).Decode(&body) != nil || len(body.Events) != 1 ||
				body.Events[0].Type != cancelEvent || r.Header.Get("Idempotency-Key") != eventKey(fixtureSession, "cancel", fixtureTurn) {
				t.Error("inspection did not send an exact keyed cancel")
			}
		}},
	)
	if err := client.Quiesce(t.Context(), req, fixtureSession, task.Claim{}); !errors.Is(err, task.ErrUnavailable) {
		t.Fatalf("quiesce error = %v, want readback pending", err)
	}
	idle := wireStep{method: http.MethodGet, path: path, body: fixtureSessionResponse(req, "idle")}
	fixture.expect(idle,
		wireStep{method: http.MethodGet, path: path + "/turns", body: page[turnResource]{Data: []turnResource{fixtureRootTurn("waiting")}}},
		idle,
		wireStep{method: http.MethodGet, path: path + "/turns", body: page[turnResource]{Data: []turnResource{fixtureRootTurn("cancelled")}}},
	)
	if verified, err := client.VerifyQuiesced(t.Context(), req, fixtureSession, task.Claim{}); err != nil || verified {
		t.Fatalf("waiting turn was quiesced: verified=%v error=%v", verified, err)
	}
	if verified, err := client.VerifyQuiesced(t.Context(), req, fixtureSession, task.Claim{}); err != nil || !verified {
		t.Fatalf("retained cancellation was not verified: verified=%v error=%v", verified, err)
	}
}

func TestInspectionNeverDeletesExecutorOnlySession(t *testing.T) {
	t.Parallel()
	fixture, client := newFixture(t)
	req := fixtureRequest(t, client, task.OrchestratorManaged)
	req.Workflow.InspectionRetention = true
	session := fixtureSessionResponse(req, "requires_action")
	session.RequiredActions = []itemResource{{Type: "environment_connection"}}
	path := sessionsPath + "/" + fixtureSession
	fixture.expect(
		wireStep{method: http.MethodGet, path: path, body: session},
		wireStep{method: http.MethodGet, path: path + "/turns", body: page[turnResource]{Data: []turnResource{}}},
		wireStep{method: http.MethodGet, path: path, status: http.StatusNotFound},
	)
	if err := client.Quiesce(t.Context(), req, fixtureSession, task.Claim{}); !errors.Is(err, task.ErrUnknown) {
		t.Fatalf("unstarted session lost inspection hold: %v", err)
	}
	if verified, err := client.VerifyQuiesced(t.Context(), req, fixtureSession, task.Claim{}); verified || !errors.Is(err, task.ErrNotFound) {
		t.Fatalf("absent session was verified: verified=%v error=%v", verified, err)
	}
}
