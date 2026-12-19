//go:build integration

package durablejourney_test

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/httpapi"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/temporalexec"
	"github.com/softcane/managed-agent-orchestrator/internal/temporalstate"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
	enumspb "go.temporal.io/api/enums/v1"
)

type editableCatalog struct {
	base       fixtureCatalog
	mu         sync.RWMutex
	generation int64
	deleted    bool
}

func (c *editableCatalog) set(generation int64, deleted bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.generation, c.deleted = generation, deleted
}

func (c *editableCatalog) Resolve(ctx context.Context, namespace, name string) (task.Workflow, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.deleted || (name != "math-review" && name != "java-service") {
		return task.Workflow{}, task.ErrNotFound
	}
	spec, err := c.base.Resolve(ctx, namespace, "repository-team")
	if err != nil {
		return task.Workflow{}, err
	}
	spec.Name, spec.Generation = name, c.generation
	if c.generation > 1 {
		for i := range 10 {
			role := fmt.Sprintf("extra-%d", i)
			spec.Roles = append(spec.Roles, task.Role{Name: role, ProfileName: "worker", Instructions: "Additional required work", OutputKinds: map[string]string{"finding": "text"}})
			spec.RequiredWork = append(spec.RequiredWork, task.WorkItem{Key: role, Role: role})
		}
	}
	return spec, nil
}

func (c *editableCatalog) ResolveProfile(ctx context.Context, namespace, name string) (task.Binding, error) {
	return c.base.ResolveProfile(ctx, namespace, name)
}

func (c *editableCatalog) FreezeCompute(ctx context.Context, namespace string, binding task.Binding) (task.Binding, error) {
	return c.base.FreezeCompute(ctx, namespace, binding)
}

type admissionOnlyRuntime struct{ task.TeamRuntime }

func (admissionOnlyRuntime) Verify(_ context.Context, binding task.Binding) (task.Binding, error) {
	return binding, nil
}

func TestTemplatesRemainSeparateAndFrozenAfterCatalogEdits(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.workers.Stop()
	f.workers = nil
	catalog := &editableCatalog{base: f.catalog, generation: 1}
	service, err := workflow.NewService(f.db.Workflows(), catalog, admissionOnlyRuntime{})
	must(t, err)
	handler, err := httpapi.NewDurable(service, f.records, httpapi.DurableConfig{Namespace: f.namespace})
	must(t, err)
	api := httptest.NewServer(handler)
	t.Cleanup(api.Close)
	path := "/v1/namespaces/" + f.namespace + "/tasks"
	var ids []string
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(f.ctx), 10*time.Second)
		defer cancel()
		for _, id := range ids {
			_ = f.temporal.TerminateWorkflow(ctx, durable.TemporalWorkflowID(f.namespace, id), "", "owned admission fixture cleanup")
		}
	})
	submit := func(name, key string) ([]byte, *temporalstate.State) {
		t.Helper()
		raw := f.request(api, http.MethodPost, path, key, map[string]any{"checkout": []string{}, "workflow": name, "goal": "Fixture goal for " + name}, http.StatusAccepted)
		receipt := decode[durable.Receipt](t, raw)
		ids = append(ids, receipt.TaskID)
		iter := f.temporal.GetWorkflowHistory(f.ctx, durable.TemporalWorkflowID(f.namespace, receipt.TaskID), "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		if !iter.HasNext() {
			t.Fatal("accepted task has no durable start event")
		}
		event, err := iter.Next()
		must(t, err)
		started := event.GetWorkflowExecutionStartedEventAttributes()
		if started == nil {
			t.Fatal("missing workflow start attributes")
		}
		var input temporalexec.TaskInput
		must(t, f.converter.FromPayloads(started.Input, &input))
		if input.State == nil {
			t.Fatal("accepted task has no frozen state")
		}
		return raw, input.State
	}
	original, math := submit("math-review", "math-1")
	_, java := submit("java-service", "java-1")
	if math.Graph.ID == java.Graph.ID || math.Graph.Workflow.Name != "math-review" || java.Graph.Workflow.Name != "java-service" {
		t.Fatal("different templates did not create separate task identities")
	}
	catalog.set(2, false)
	_, expanded := submit("math-review", "math-2")
	if expanded.Graph.Workflow.Generation != 2 || len(expanded.Graph.Workflow.Roles) != len(math.Graph.Workflow.Roles)+10 || len(expanded.Graph.Workflow.RequiredWork) != len(math.Graph.Workflow.RequiredWork)+10 {
		t.Fatal("new task did not capture ten added roles and work items")
	}
	catalog.set(2, true)
	retried := f.request(api, http.MethodPost, path, "math-1", map[string]any{"checkout": []string{}, "workflow": "math-review", "goal": "Fixture goal for math-review"}, http.StatusAccepted)
	if !bytes.Equal(original, retried) {
		t.Fatal("deleted template changed original admission receipt")
	}
	saved, found, err := f.db.Workflows().Replay(f.ctx, f.namespace, "math-1", math.Digest)
	must(t, err)
	if !found || saved.Workflow.Generation != 1 || len(saved.Workflow.RequiredWork) != len(math.Graph.Workflow.RequiredWork) {
		t.Fatal("template edit changed the first task's frozen recipe")
	}
	f.request(api, http.MethodPost, path, "math-1", map[string]any{"checkout": []string{}, "workflow": "java-service", "goal": "changed"}, http.StatusConflict)
	f.request(api, http.MethodPost, path, "math-3", map[string]any{"checkout": []string{}, "workflow": "math-review", "goal": "new"}, http.StatusNotFound)
	if f.stats().Creates != 0 {
		t.Fatal("admission-only fixture started provider sessions")
	}
}
