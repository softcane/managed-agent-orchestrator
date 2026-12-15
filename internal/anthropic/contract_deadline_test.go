package anthropic

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

func TestHistoryPaginationBeyondFormerCeiling(t *testing.T) {
	t.Parallel()
	client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		page, _ := strconv.Atoi(r.URL.Query().Get("page"))
		next := ""
		if page < 101 {
			next = strconv.Itoa(page + 1)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": []eventResource{{Type: "agent.custom_tool_use", ID: fmt.Sprintf("sevt_%d", page)}}, "next_page": next,
		})
	})
	events, err := client.listEvents(t.Context(), testCreate(), testSession, "agent.custom_tool_use")
	if err != nil || len(events) != 102 {
		t.Fatalf("complete history: count=%d error=%v", len(events), err)
	}
}

func TestDeadlineContractRejectsNativeBudgetAndDoesNotAdvertiseActions(t *testing.T) {
	t.Parallel()
	client := testClient(t, func(http.ResponseWriter, *http.Request) { t.Error("unexpected provider request") })
	binding := testBinding()
	binding.Mode, binding.ContractVersion = task.Hosted, task.DeadlineContract
	binding.RuntimeScope = client.bindingScope(binding)
	if err := client.ValidateBinding(binding); err != nil {
		t.Fatal(err)
	}
	for _, tool := range workflowTools() {
		if strings.HasPrefix(tool.Name, "workflow_action") {
			t.Fatalf("unsupported external-job tool advertised: %s", tool.Name)
		}
	}
	binding.BudgetUSDCents = 50
	if err := client.ValidateBinding(binding); err == nil {
		t.Fatal("removed native budget override accepted")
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

func TestEventHistoryResumesAndRefreshesTail(t *testing.T) {
	t.Parallel()
	var resumed, refreshed atomic.Bool
	first := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		page, _ := strconv.Atoi(r.URL.Query().Get("page"))
		if resumed.Load() && page != 101 {
			t.Errorf("resumed page=%d, want 101", page)
		}
		if page == 101 && !resumed.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		next := ""
		if page < 101 {
			next = strconv.Itoa(page + 1)
		}
		events := []eventResource{{Type: "agent.custom_tool_use", ID: fmt.Sprintf("sevt_%d", page)}}
		if refreshed.Load() {
			events = append(events, eventResource{Type: "agent.custom_tool_use", ID: "new_tail_event"})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": events, "next_page": next})
	})
	store := make(testHistoryPages)
	first.history = store
	request := testCreate()
	request.Workflow.ContractVersion = task.DeadlineContract
	_, err := first.listEvents(t.Context(), request, testSession, "agent.custom_tool_use")
	if !errors.Is(err, task.ErrUnavailable) || len(store) != 101 {
		t.Fatalf("interrupted history: prefix pages=%d error=%v", len(store), err)
	}
	resumed.Store(true)
	second, err := New(Config{
		BaseURL: first.baseURL, Account: first.account, APIKey: testAPIKey, WorkspaceID: testWorkspace,
		EnvironmentID: testEnv, EnvironmentKey: testEnvironmentKey, History: store,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	events, err := second.listEvents(ctx, request, testSession, "agent.custom_tool_use")
	if err != nil || len(events) != 102 {
		t.Fatalf("resumed history: events=%d error=%v", len(events), err)
	}
	refreshed.Store(true)
	events, err = second.listEvents(ctx, request, testSession, "agent.custom_tool_use")
	if err != nil || len(events) != 103 || events[102].ID != "new_tail_event" {
		t.Fatalf("refreshed history: events=%d error=%v", len(events), err)
	}
}

func TestDeadlineContractFiltersSavedExternalTools(t *testing.T) {
	want := workflowTools()
	agent := agentResource{Tools: []json.RawMessage{
		json.RawMessage(`{"type":"custom","name":"workflow_action"}`),
		json.RawMessage(`{"type":"custom","name":"workflow_actions"}`),
		json.RawMessage(`{"type":"custom","name":"non_orchestrator"}`),
	}}
	filtered, err := mergeManagedTools(agent, want)
	if err != nil || len(filtered) != len(want)+1 || string(filtered[0]) != string(agent.Tools[2]) {
		t.Fatalf("v2 saved tools = %s, error=%v", filtered, err)
	}

}

func TestEventHistoryRejectsMissingPageEvidence(t *testing.T) {
	t.Parallel()
	client := testClient(t, func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"data": nil})
	})
	req := testCreate()
	req.Workflow.ContractVersion = task.DeadlineContract
	if _, err := client.listEvents(t.Context(), req, testSession, "agent.custom_tool_use"); !errors.Is(err, task.ErrUnknown) {
		t.Fatalf("single-deadline null event data error = %v, want unknown evidence", err)
	}
}
