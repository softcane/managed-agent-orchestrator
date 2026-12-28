//go:build integration && restore

package durablejourney_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/httpapi"
	"github.com/softcane/managed-agent-orchestrator/internal/temporalpayload"
	"github.com/softcane/managed-agent-orchestrator/internal/temporalstate"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
	"github.com/softcane/managed-agent-orchestrator/test/team/sim"
	"k8s.io/apimachinery/pkg/util/validation"
)

// TestRestoreArchivedTask runs in a new process after the full Temporal journey.
// Only the copied encrypted archive backs the API. No Temporal client, original
// worker, Kubernetes catalog or provider connection is available for reads.
func TestRestoreArchivedTask(t *testing.T) {
	dir := os.Getenv("TEMPORAL_EVIDENCE_DIR")
	if dir == "" {
		t.Fatal("set TEMPORAL_EVIDENCE_DIR to the completed simulator journey")
	}
	raw, err := os.ReadFile(filepath.Join(dir, "durable-http-journey.json"))
	must(t, err)
	var evidence struct {
		Task       durable.Task    `json:"task"`
		WorkflowID string          `json:"temporal_workflow_id"`
		Receipt    durable.Receipt `json:"original_submission_receipt"`
		Result     json.RawMessage `json:"original_result"`
	}
	must(t, json.Unmarshal(raw, &evidence))
	ns, id := evidence.Task.Namespace, evidence.Task.ID
	result := decode[workflow.Result](t, evidence.Result)
	if len(validation.IsDNS1123Label(ns)) != 0 || evidence.Task.State != "completed" ||
		evidence.Receipt.Namespace != ns || evidence.Receipt.TaskID != id || result.TaskID != id || result.ID == "" ||
		evidence.WorkflowID != durable.TemporalWorkflowID(ns, id) {
		t.Fatal("inconsistent completed task evidence")
	}
	root := t.TempDir()
	must(t, os.CopyFS(root, os.DirFS(filepath.Join(dir, ns, "artifacts"))))
	handler := func(key []byte) http.Handler {
		t.Helper()
		archive, err := temporalpayload.NewArchive(key, root)
		must(t, err)
		db := temporalstate.NewClient(nil, temporalstate.Config{Namespace: ns, Archive: archive})
		records, err := durable.NewService(db.Durable())
		must(t, err)
		runtime := newProviderRegistry(t, "https://provider.fixture.invalid", &http.Client{Transport: handlerTransport{handler: http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
			t.Fatal("archive restore contacted a provider")
		})}}, sim.ClaudeEnvironment)
		graph, err := workflow.NewService(db.Workflows(), fixtureCatalog{namespace: ns}, runtime)
		must(t, err)
		h, err := httpapi.NewDurable(graph, records, httpapi.DurableConfig{Namespace: ns})
		must(t, err)
		return h
	}
	path := "/v1/namespaces/" + ns + "/tasks/" + id
	get := func(h http.Handler, suffix string, status int) []byte {
		t.Helper()
		response := httptest.NewRecorder()
		h.ServeHTTP(response, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path+suffix, nil))
		if response.Code != status {
			t.Fatalf("restore GET %s returned %d, want %d", suffix, response.Code, status)
		}
		return response.Body.Bytes()
	}
	key := journeyKey()
	wrong := key
	wrong[0] ^= 1
	get(handler(wrong[:]), "/results/"+result.ID, http.StatusServiceUnavailable)
	restored := handler(key[:])
	var status struct {
		durable.Task
		WorkflowID string `json:"temporal_workflow_id"`
	}
	must(t, json.Unmarshal(get(restored, "", http.StatusOK), &status))
	if status.WorkflowID != evidence.WorkflowID || !reflect.DeepEqual(status.Task, evidence.Task) {
		t.Fatal("restored task, deadline, attempts, commands or audit trail changed")
	}
	var original bytes.Buffer
	must(t, json.Compact(&original, evidence.Result))
	if !bytes.Equal(bytes.TrimSpace(get(restored, "/results/"+result.ID, http.StatusOK)), original.Bytes()) {
		t.Fatal("restored result differs from the original HTTP response")
	}
}
