package openai

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

func TestHistoryPaginationHasNoLifetimePageQuota(t *testing.T) {
	t.Parallel()
	fixture, client := newFixture(t)
	for i := range 102 {
		fixture.expect(wireStep{method: http.MethodGet, path: "/history", status: http.StatusOK,
			body: map[string]any{"data": []string{fmt.Sprint(i)}, "has_more": i < 101, "last_id": fmt.Sprintf("item_%d", i)}})
	}
	items, err := listPages[string](t.Context(), client, "/history", url.Values{})
	if err != nil || len(items) != 102 {
		t.Fatalf("complete history beyond former page ceiling: count=%d error=%v", len(items), err)
	}
}

func TestDeadlineContractRejectsSessionTimeout(t *testing.T) {
	t.Parallel()
	_, client := newFixture(t)
	binding := fixtureBinding(task.Hosted)
	binding.ContractVersion = task.DeadlineContract
	if err := client.ValidateBinding(binding); err != nil {
		t.Fatal(err)
	}
	binding.TimeoutSeconds = 60
	if err := client.ValidateBinding(binding); err == nil {
		t.Fatal("v2 must not accept an internal session timeout override")
	}
}

type testHistoryPages map[[4]string][]byte

func (p testHistoryPages) LoadHistoryPage(_ context.Context, namespace, taskID, scan, cursor string) ([]byte, error) {
	return p[[4]string{namespace, taskID, scan, cursor}], nil
}

func (p testHistoryPages) SaveHistoryPage(_ context.Context, namespace, taskID, scan, cursor string, page []byte) error {
	p[[4]string{namespace, taskID, scan, cursor}] = page
	return nil
}

func (p testHistoryPages) ClearHistoryScan(_ context.Context, namespace, taskID, scan string) error {
	for key := range p {
		if key[0] == namespace && key[1] == taskID && key[2] == scan {
			delete(p, key)
		}
	}
	return nil
}

func TestHistoryResumesAfterClientRestart(t *testing.T) {
	t.Parallel()
	fixture, first := newFixture(t)
	store := make(testHistoryPages)
	first.history = store
	request := task.CreateRequest{Namespace: "research", TaskID: "child-a", ParentTaskID: "team-a",
		Workflow: task.Workflow{ContractVersion: task.DeadlineContract}}
	for index := range 101 {
		fixture.expect(wireStep{method: http.MethodGet, path: "/history",
			body: page[string]{Data: []string{fmt.Sprint(index)}, HasMore: true, LastID: fmt.Sprintf("item_%d", index)}})
	}
	fixture.expect(wireStep{method: http.MethodGet, path: "/history", status: http.StatusServiceUnavailable})
	if _, err := listPages[string](first.historyContext(t.Context(), request, "test"), first, "/history", url.Values{}); !errors.Is(err, task.ErrUnavailable) {
		t.Fatalf("incomplete scan error = %v", err)
	}
	if len(store) != 101 {
		t.Fatalf("saved prefixes = %d, want 101", len(store))
	}
	second, err := New(Config{
		BaseURL: first.baseURL, Account: first.account, APIKey: first.apiKey,
		OrganizationID: first.organizationID, ProjectID: first.projectID, History: store,
	})
	if err != nil {
		t.Fatal(err)
	}
	fixture.expect(wireStep{method: http.MethodGet, path: "/history", body: page[string]{Data: []string{"101"}},
		check: func(r *http.Request) {
			if after := r.URL.Query().Get("after"); after != "item_100" {
				t.Errorf("resumed cursor=%q, want item_100", after)
			}
		}})
	items, err := listPages[string](second.historyContext(t.Context(), request, "test"), second, "/history", url.Values{})
	if err != nil || len(items) != 102 || len(store) != 0 {
		t.Fatalf("resumed history: items=%d remaining pages=%d error=%v", len(items), len(store), err)
	}
}

func TestDeadlineContractFiltersSavedExternalTools(t *testing.T) {
	saved := []json.RawMessage{
		json.RawMessage(`{"type":"function","name":"workflow_action"}`),
		json.RawMessage(`{"type":"function","name":"workflow_actions"}`),
		json.RawMessage(`{"type":"function","name":"non_orchestrator"}`),
	}
	tools, err := mergedTools(saved, nil)
	if err != nil || len(tools) != 1 || string(tools[0]) != string(saved[2]) {
		t.Fatalf("v2 saved tools = %s, error=%v", tools, err)
	}

}

func TestHistoryRefreshesTransitionalItemsAfterInterruption(t *testing.T) {
	t.Parallel()
	fixture, client := newFixture(t)
	store := make(testHistoryPages)
	client.history = store
	req := task.CreateRequest{Namespace: "testing", TaskID: "child", Workflow: task.Workflow{ContractVersion: task.DeadlineContract}}
	ctx := client.historyContext(t.Context(), req, "test")
	transitional := itemResource{ID: "output_one", Type: functionOutput, Status: "in_progress"}
	fixture.expect(
		wireStep{method: http.MethodGet, path: "/history", body: page[itemResource]{Data: []itemResource{transitional}, HasMore: true, LastID: transitional.ID}},
		wireStep{method: http.MethodGet, path: "/history", status: http.StatusServiceUnavailable},
	)
	if _, err := listPages[itemResource](ctx, client, "/history", url.Values{}); !errors.Is(err, task.ErrUnavailable) || len(store) != 0 {
		t.Fatalf("transitional prefix persisted or read completed, pages=%d error=%v", len(store), err)
	}
	transitional.Status = "completed"
	fixture.expect(
		wireStep{method: http.MethodGet, path: "/history", body: page[itemResource]{Data: []itemResource{transitional}, HasMore: true, LastID: transitional.ID}},
		wireStep{method: http.MethodGet, path: "/history", body: page[itemResource]{Data: []itemResource{}}},
	)
	items, err := listPages[itemResource](ctx, client, "/history", url.Values{})
	if err != nil || len(items) != 1 || items[0].Status != "completed" {
		t.Fatalf("transitional evidence remained stale: items=%v error=%v", items, err)
	}
}

func TestDeadlineContractReplyPreparationErrorsProveNoDispatch(t *testing.T) {
	t.Parallel()
	fixture, client := newFixture(t)
	req := fixtureRequest(t, client, task.Hosted)
	req.Workflow.ContractVersion = task.DeadlineContract
	req.Workflow.Binding.ContractVersion = task.DeadlineContract
	req.Workflow.Binding.TimeoutSeconds = 0
	call := fixtureCallItem()
	session := fixtureSessionResponse(req, "requires_action")
	session.RequiredActions = []itemResource{call}
	sessionPath := sessionsPath + "/" + fixtureSession
	reply := task.ToolReply{Call: toolCall(call), Content: "confirmed"}
	fixture.expect(
		wireStep{method: http.MethodGet, path: sessionPath, body: session},
		wireStep{method: http.MethodGet, path: sessionPath + "/turns/" + fixtureTurn, status: http.StatusServiceUnavailable},
	)
	if err := client.SubmitReply(t.Context(), req, fixtureSession, reply); !errors.Is(err, task.ErrNotDispatched) || !errors.Is(err, task.ErrUnavailable) {
		t.Fatalf("preparation failure classification = %v", err)
	}
	fixture.expect(
		wireStep{method: http.MethodGet, path: sessionPath, body: session},
		wireStep{method: http.MethodGet, path: sessionPath + "/turns/" + fixtureTurn, body: fixtureRootTurn("in_progress")},
		wireStep{method: http.MethodPost, path: sessionPath + "/events", status: http.StatusServiceUnavailable},
	)
	if err := client.SubmitReply(t.Context(), req, fixtureSession, reply); errors.Is(err, task.ErrNotDispatched) || !errors.Is(err, task.ErrUnknown) {
		t.Fatalf("dispatched failure classification = %v", err)
	}
}
