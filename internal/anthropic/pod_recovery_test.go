package anthropic

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

func TestPodRecoverySettlesOnlyOwnedUnansweredNativeCalls(t *testing.T) {
	req := testCreate()
	req.Workflow.Binding.Mode = task.SelfHosted
	var answered, foreign, denied, stopped atomic.Bool
	var posts atomic.Int32
	handler := func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET " + testSessionPath:
			_, _ = io.WriteString(w, sessionJSON(req, testSession, "idle"))
		case "GET " + testWorkPath + "/" + testWork:
			sid := testSession
			if foreign.Load() {
				sid = "sesn_foreign"
			}
			state := "active"
			if stopped.Load() {
				state = "stopped"
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"id": testWork, "type": "work", "environment_id": testEnv, "state": state, "latest_heartbeat_at": "2026-12-03T19:00:00Z", "data": map[string]string{"type": "session", "id": sid}})
		case "GET " + testSessionPath + "/events":
			permission := "allow"
			if denied.Load() {
				permission = "ask"
			}
			events := []eventResource{
				{Type: "agent.tool_use", ID: "sevt_finished", Name: "write", EvaluatedPermission: "allow"},
				{Type: "user.tool_result", ID: "sevt_done", ToolUseID: "sevt_finished"},
				{Type: "agent.tool_use", ID: "sevt_pending", Name: "bash", EvaluatedPermission: permission},
				{Type: "agent.custom_tool_use", ID: "sevt_workflow", Name: "workflow_result"},
				{Type: "agent.tool_use", ID: "sevt_hosted", Name: "web_search"},
			}
			if answered.Load() {
				events = append(events, eventResource{Type: "user.tool_result", ID: "sevt_recovery", ToolUseID: "sevt_pending", IsError: true})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"data": events})
		case "POST " + testSessionPath + "/events":
			var body struct {
				Events []eventRequest `json:"events"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			if len(body.Events) != 1 {
				t.Fatal("wrong result count")
			}
			e := body.Events[0]
			if e.Type != "user.tool_result" || e.ToolUseID != "sevt_pending" || e.CustomToolUseID != "" || e.IsError == nil || !*e.IsError || len(e.Content) != 1 || e.Content[0].Text != interruptedToolText {
				t.Fatal("incorrect interruption result")
			}
			posts.Add(1)
			answered.Store(true)
			_ = json.NewEncoder(w).Encode(map[string]any{"data": []eventResource{{Type: "user.tool_result", ID: "sevt_recovery", ToolUseID: "sevt_pending"}}})
		default:
			t.Fatalf("unexpected endpoint %s %s", r.Method, r.URL.Path)
		}
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token, workspace := testAPIKey, testWorkspace
		if r.Method == http.MethodPost {
			token = "fixture-session-token"
			workspace = ""
		}
		if r.Header.Get("Authorization") != "Bearer "+token || r.Header.Get("Anthropic-Workspace-Id") != workspace {
			t.Error("interruption used the wrong credential scope")
			w.WriteHeader(http.StatusForbidden)
			return
		}
		handler(w, r)
	}))
	t.Cleanup(server.Close)
	client, err := New(Config{BaseURL: server.URL, Account: "local", WorkspaceID: testWorkspace, APIKey: testAPIKey, EnvironmentID: testEnv, EnvironmentKey: testEnvironmentKey, HTTPClient: server.Client()})
	if err != nil {
		t.Fatal(err)
	}
	req.Workflow.Binding.RuntimeScope = client.bindingScope(req.Workflow.Binding)
	req.Workflow.Binding.QueueScope = client.queueScope(testEnv)
	claim := task.Claim{ID: testWork, SessionID: testSession, Secret: base64.RawURLEncoding.EncodeToString([]byte(`{"sessions_token":"fixture-session-token"}`))}
	snapshot, err := client.PreparePodRecovery(t.Context(), req, testSession, claim)
	if snapshot.LastHeartbeat != "2026-12-03T19:00:00Z" {
		t.Fatal("old worker lease fence missing")
	}
	calls := snapshot.Tools
	if err != nil || len(calls) != 1 || calls[0].ID != "sevt_pending" {
		t.Fatalf("wrong interrupted set: %+v %v", calls, err)
	}
	stopped.Store(true)
	if _, err := client.PreparePodRecovery(t.Context(), req, testSession, claim); !errors.Is(err, task.ErrConflict) {
		t.Fatal("stopped claim authorized a replacement worker", err)
	}
	stopped.Store(false)
	foreign.Store(true)
	if err := client.ReportInterruptedTool(t.Context(), req, testSession, claim, calls[0]); !errors.Is(err, task.ErrNotDispatched) {
		t.Fatal("foreign work authorized result", err)
	}
	foreign.Store(false)
	denied.Store(true)
	if _, err := client.PreparePodRecovery(t.Context(), req, testSession, claim); !errors.Is(err, task.ErrUnknown) {
		t.Fatal("unconfirmed permission accepted", err)
	}
	denied.Store(false)
	if err := client.ReportInterruptedTool(t.Context(), req, testSession, claim, calls[0]); err != nil {
		t.Fatal(err)
	}
	if ok, err := client.InterruptedToolSettled(t.Context(), req, testSession, claim, calls[0]); err != nil || !ok {
		t.Fatal("native receipt missing", err)
	}
	if err := client.ReportInterruptedTool(t.Context(), req, testSession, claim, calls[0]); err != nil || posts.Load() != 1 {
		t.Fatal("settled call was overwritten", err)
	}
}

func TestCleanupForceStopsWorkAlreadyStopping(t *testing.T) {
	var stopped atomic.Bool
	client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET " + testWorkPath + "/" + testWork:
			state := "stopping"
			if stopped.Load() {
				state = "stopped"
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"type": "work", "id": testWork, "environment_id": testEnv, "state": state, "data": map[string]string{"type": "session", "id": testSession}})
		case "POST " + testWorkPath + "/" + testWork + "/stop":
			body, err := io.ReadAll(r.Body)
			if err != nil || string(body) != `{"force":true}` {
				t.Error("cleanup did not escalate graceful stop")
			}
			stopped.Store(true)
			w.WriteHeader(http.StatusOK)
		default:
			t.Errorf("unexpected endpoint %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	binding := testBinding()
	binding.RuntimeScope = client.runtimeScope(testEnv)
	if err := client.StopWork(t.Context(), binding, task.Claim{ID: testWork, SessionID: testSession}); err != nil || !stopped.Load() {
		t.Fatal("dead worker kept cleanup waiting", err)
	}
}
