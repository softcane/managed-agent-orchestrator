package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
)

func TestInspectionStatusAndExplicitCleanup(t *testing.T) {
	t.Parallel()
	store := &httpJourneyStore{tasks: map[string]durable.Task{
		"research/inspection": {ID: "inspection", Namespace: "research", Backend: durable.Backend,
			ContractVersion: task.DeadlineContract, InspectionRetention: true,
			State: "completed", DesiredState: durable.Running, Deadline: time.Now().Add(-time.Minute)},
	}}
	records, err := durable.NewService(store)
	if err != nil {
		t.Fatal(err)
	}
	graph := &httpJourneyGraph{store: store, record: workflow.Record{
		ID: "inspection", Namespace: "research", CallerIdentity: "owner", State: "closed",
		Workflow: task.Workflow{InspectionRetention: true},
		Members: []workflow.Member{{ID: "worker", State: task.Closed, ResourcesRetained: true,
			SessionID: "session-retained", SandboxName: "binding-retained"}},
	}}
	handler, err := NewDurable(graph, records, DurableConfig{Namespace: "research"})
	if err != nil {
		t.Fatal(err)
	}
	request := func(method, path, token, key, body string) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+token)
		if key != "" {
			r.Header.Set("Idempotency-Key", key)
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		return w
	}
	const path = "/v1/namespaces/research/tasks/inspection"
	response := request(http.MethodGet, path, "owner-token", "", "")
	var status durableStatus
	if response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &status) != nil {
		t.Fatalf("unexpected inspection status %d", response.Code)
	}
	if status.Graph.CleanupState != "retained" || !status.Graph.Members[0].ResourcesRetained || !status.InspectionRetention {
		t.Fatal("logical closure must not claim deletion of retained resources")
	}
	first := request(http.MethodPost, path+"/commands", "owner-token", "cleanup", `{"kind":"cleanup"}`)
	replay := request(http.MethodPost, path+"/commands", "owner-token", "cleanup", `{"kind":"cleanup"}`)
	if first.Code != http.StatusAccepted || replay.Code != http.StatusAccepted || first.Body.String() != replay.Body.String() {
		t.Fatal("explicit cleanup must retain an immutable receipt after task expiry")
	}
	saved, err := records.Get(t.Context(), "research", "inspection")
	if err != nil || !saved.CleanupRequested || saved.State != "completed" || saved.AllowsNewWork(time.Now()) {
		t.Fatal("cleanup changed the saved outcome or retained mutation authority")
	}
}
