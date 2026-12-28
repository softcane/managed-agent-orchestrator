package httpapi

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/telemetry"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
	"k8s.io/apimachinery/pkg/util/validation"
	kjson "sigs.k8s.io/json"
)

// TemporalTeamService admits only Temporal-owned tasks and reads saved graph evidence.
type TemporalTeamService interface {
	StartTemporal(context.Context, string, string, string, task.Input) (workflow.Record, bool, error)
	Get(context.Context, string, string) (workflow.Record, error)
	GetResult(context.Context, string, string, string) (workflow.Result, error)
}

// DurableService owns command acceptance, lifecycle guards, and durable projections.
type DurableService interface {
	Get(context.Context, string, string) (durable.Task, error)
	Command(context.Context, string, string, string, string, durable.CommandInput) (durable.Receipt, bool, error)
}

// DurableConfig selects the catalog namespace. Access control belongs to the deployment.
type DurableConfig struct {
	Namespace string
	Logger    *slog.Logger
	Ready     func(context.Context) bool
}
type durableCaller struct{ namespace, actor string }
type durableHandler struct {
	graph     TemporalTeamService
	records   DurableService
	namespace string
	logger    *slog.Logger
}

// NewDurable constructs the namespace-scoped API without built-in authentication.
func NewDurable(graph TemporalTeamService, records DurableService, cfg DurableConfig) (http.Handler, error) {
	if graph == nil || records == nil || len(validation.IsDNS1123Label(cfg.Namespace)) != 0 {
		return nil, errors.New("httpapi: invalid namespace configuration")
	}
	h := &durableHandler{graph: graph, records: records, namespace: cfg.Namespace, logger: cfg.Logger}
	mux := newMux(cfg.Ready)
	mux.HandleFunc("POST /v1/namespaces/{namespace}/tasks", h.scoped(h.start))
	mux.HandleFunc("GET /v1/namespaces/{namespace}/tasks/{id}", h.scoped(h.get))
	mux.HandleFunc("POST /v1/namespaces/{namespace}/tasks/{id}/commands", h.scoped(h.command))
	mux.HandleFunc("GET /v1/namespaces/{namespace}/tasks/{id}/results/{result_id}", h.scoped(h.result))
	for _, collection := range []string{"results", "plan", "questions", "commands", "audit"} {
		mux.HandleFunc("GET /v1/namespaces/{namespace}/tasks/{id}/"+collection, h.scoped(h.collection(collection)))
	}
	return secureHeaders(mux), nil
}
func (h *durableHandler) scoped(next func(http.ResponseWriter, *http.Request, durableCaller)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if h.logger != nil {
			response := &requestResponse{ResponseWriter: w}
			w = response
			defer h.logFailure(r, response)
		}
		if r.PathValue("namespace") != h.namespace {
			writeError(w, http.StatusNotFound, "not_found")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
		defer cancel()
		next(w, r.WithContext(ctx), durableCaller{namespace: h.namespace, actor: "external"})
	}
}

func (h *durableHandler) start(w http.ResponseWriter, r *http.Request, c durableCaller) {
	var input struct {
		Checkout     []string                        `json:"checkout"`
		Workflow     string                          `json:"workflow"`
		Goal         string                          `json:"goal"`
		Repositories map[string]task.RepositoryInput `json:"repositories,omitempty"`
		WorkBoard    *task.WorkBoard                 `json:"work_board,omitempty"`
		Acceptance   []string                        `json:"acceptance,omitempty"`
	}
	key, ok := readDurableMutation(w, r, &input)
	if !ok {
		return
	}
	if input.Checkout == nil {
		writeError(w, http.StatusBadRequest, "invalid_request")
		return
	}
	graph, created, err := h.graph.StartTemporal(r.Context(), c.namespace, key, c.actor, task.Input{Checkout: input.Checkout, Workflow: input.Workflow, Text: input.Goal, Repositories: input.Repositories, WorkBoard: input.WorkBoard, Acceptance: input.Acceptance})
	if err != nil {
		writeServiceError(w, err)
		return
	}
	attrs := append(telemetry.TaskAttrs(graph.Namespace, graph.ID), slog.Bool("replay", !created))
	telemetry.LogAttrs(r.Context(), h.logger, slog.LevelInfo, "task_accepted", attrs...)

	// Submission always returns the immutable acceptance receipt. Status carries
	// current delivery/application state, so replay never changes this response.
	writeJSON(w, http.StatusAccepted, durable.Receipt{
		ID: graph.ID, TaskID: graph.ID, Namespace: graph.Namespace, RequestID: key, Kind: "submit", Actor: c.actor, State: durable.Saved, CreatedAt: graph.CreatedAt,
	})
}

// ownedGraph reads task state within the configured namespace.
func (h *durableHandler) ownedGraph(w http.ResponseWriter, r *http.Request, c durableCaller) (workflow.Record, bool) {
	graph, err := h.graph.Get(r.Context(), c.namespace, r.PathValue("id"))
	if err != nil {
		writeServiceError(w, err)
		return workflow.Record{}, false
	}
	if response, ok := w.(*requestResponse); ok {
		response.taskID = graph.ID
	}
	return graph, true
}

func (h *durableHandler) get(w http.ResponseWriter, r *http.Request, c durableCaller) {
	graph, ok := h.ownedGraph(w, r, c)
	if !ok {
		return
	}
	record, err := h.records.Get(r.Context(), c.namespace, graph.ID)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, durableStatus{
		Task: record, Graph: durableGraphView(graph), GraphRevision: graph.Revision,
		TemporalWorkflowID: durable.TemporalWorkflowID(graph.Namespace, graph.ID),
	})
}

func (h *durableHandler) command(w http.ResponseWriter, r *http.Request, c durableCaller) {
	if _, ok := h.ownedGraph(w, r, c); !ok {
		return
	}
	var input durable.CommandInput
	key, ok := readDurableMutation(w, r, &input)
	if !ok {
		return
	}
	receipt, created, err := h.records.Command(r.Context(), c.namespace, r.PathValue("id"), c.actor, key, input)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	attrs := telemetry.TaskAttrs(receipt.Namespace, receipt.TaskID)
	attrs = append(attrs, telemetry.CommandAttrs(receipt.ID, receipt.Kind)...)
	attrs = append(attrs, slog.Bool("replay", !created))
	telemetry.LogAttrs(r.Context(), h.logger, slog.LevelInfo, "command_accepted", attrs...)
	writeJSON(w, http.StatusAccepted, receipt)
}

func (h *durableHandler) result(w http.ResponseWriter, r *http.Request, c durableCaller) {
	if _, ok := h.ownedGraph(w, r, c); !ok {
		return
	}
	// Require a durable task record before exposing graph evidence through this API.
	if _, err := h.records.Get(r.Context(), c.namespace, r.PathValue("id")); err != nil {
		writeServiceError(w, err)
		return
	}
	result, err := h.graph.GetResult(r.Context(), c.namespace, r.PathValue("id"), r.PathValue("result_id"))
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, workflowResultResponse{
		CompleteTask: result.CompleteTask, TestReport: result.TestReport, TestReportSource: result.TestReportSource, Repositories: result.Repositories, ID: result.ID, TaskID: result.TaskID, MemberID: result.MemberID, Role: result.Role, WorkKey: result.WorkKey, Outcome: result.Outcome,
		Outputs: result.Outputs, References: result.References, RespondingTo: result.RespondingTo, Limitations: result.Limitations, CreatedAt: result.CreatedAt,
	})
}

func (h *durableHandler) collection(name string) func(http.ResponseWriter, *http.Request, durableCaller) {
	return func(w http.ResponseWriter, r *http.Request, c durableCaller) {
		graph, ok := h.ownedGraph(w, r, c)
		if !ok {
			return
		}
		record, err := h.records.Get(r.Context(), c.namespace, r.PathValue("id"))
		if err != nil {
			writeServiceError(w, err)
			return
		}
		switch name {
		case "plan":
			writeDurablePage(w, r, record.Plans)
		case "questions":
			writeDurablePage(w, r, record.Questions)
		case "commands":
			writeDurablePage(w, r, record.Commands)
		case "audit":
			writeDurablePage(w, r, record.Audit)
		case "results":
			writeDurablePage(w, r, graph.Results)

		}
	}
}

func readDurableMutation(w http.ResponseWriter, r *http.Request, target any) (string, bool) {
	keys := r.Header.Values("Idempotency-Key")
	if len(keys) != 1 || keys[0] == "" || len(keys[0]) > 128 {
		writeError(w, http.StatusBadRequest, "invalid_request")
		return "", false
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxStartBody))
	if err != nil {
		if _, large := errors.AsType[*http.MaxBytesError](err); large {
			writeError(w, http.StatusRequestEntityTooLarge, "request_too_large")
		} else {
			writeError(w, http.StatusBadRequest, "invalid_request")
		}
		return "", false
	}
	strict, err := kjson.UnmarshalStrict(raw, target)
	if err != nil || len(strict) != 0 || !utf8.Valid(raw) || len(raw) == 0 || strings.TrimSpace(string(raw)) == "null" {
		writeError(w, http.StatusBadRequest, "invalid_request")
		return "", false
	}
	return keys[0], true
}

// durableStatus flattens durable progress while nesting the separately observed graph.
// The two revisions identify separately read projections rather than an atomic snapshot.
type durableStatus struct {
	durable.Task
	Graph              workflowResponse `json:"graph"`
	GraphRevision      int64            `json:"graph_revision"`
	TemporalWorkflowID string           `json:"temporal_workflow_id"`
}

func durableGraphView(record workflow.Record) workflowResponse {
	view := workflowResponse{Checkout: record.Checkout, WorkBoard: record.WorkBoard, Repositories: make(map[string]repositoryResponse, len(record.Repositories)),
		CleanupState: retainedCleanupState(record), ID: record.ID, Namespace: record.Namespace, Workflow: record.Workflow.Name, State: record.State,
		WorkRevision: record.WorkRevision, CompletedRevision: record.CompletedRevision, CreatedAt: record.CreatedAt,
		UpdatedAt: record.UpdatedAt, Deadline: record.Deadline, StopRequested: record.StopRequested,
		LatestResultID: record.LatestResultID, Reason: record.Reason, Results: record.Results,
		Members: make([]memberResponse, 0, len(record.Members)), Deliveries: make([]deliveryResponse, 0, len(record.Deliveries)),
	}
	if record.Workflow.Policy != nil {
		view.ReviewRequired = record.Workflow.Policy.RequireIndependentReview
	}
	for _, m := range record.Members {
		repositories := make(map[string]checkoutResponse, len(m.Workflow.Repositories))
		for alias, r := range m.Workflow.Repositories {
			repositories[alias] = checkoutResponse{Access: r.Access, Branch: r.Branch, BaseCommit: r.BaseCommit}
		}
		b := m.Workflow.Binding.ForRuntime(m.RuntimeEnvironmentID)
		view.Members = append(view.Members, memberResponse{Checkpoint: m.Checkpoint, Repositories: repositories,
			CreateFailure:     m.CreateFailure,
			ResourcesRetained: m.ResourcesRetained, ClaimPollHistory: m.ClaimPollHistory, ClaimObservation: m.ClaimObservation, RecoveryCause: m.RecoveryCause, ExecutionID: m.ExecutionID, Attempt: m.Attempt, PriorExecutions: m.PriorExecutions, ID: m.ID, ParentMemberID: m.ParentMemberID, Role: m.Role, WorkKey: m.WorkKey, Provider: b.Provider, Account: b.Account,
			Profile: b.ProfileName, AgentID: b.AgentID, EnvironmentID: b.EnvironmentID, RuntimeEnvironmentID: m.RuntimeEnvironmentID,
			Mode: b.Mode, Dependencies: m.Dependencies, State: m.State, SessionID: m.SessionID, SandboxName: m.SandboxName,
			ResultID: m.ResultID, Outcome: m.Outcome, Reason: m.Reason, StopRequested: m.StopRequested, AwaitingResponse: m.AwaitingResponse,
			ProtocolHeld: m.ProtocolHeld,
		})
	}
	for _, d := range record.Deliveries {
		view.Deliveries = append(view.Deliveries, deliveryResponse{ID: d.ID, SenderID: d.SenderID, RecipientID: d.RecipientID,
			LogicalReceived: workflow.DeliveryReceived(record, d), SupersededBy: d.SupersededBy,
			Attempted: d.Attempted, Confirmed: d.Confirmed, RequiresResponse: d.RequiresResponse, Responded: d.Responded, Held: d.Held, Reason: d.Reason})
	}
	for name, repo := range record.Repositories {
		view.Repositories[name] = repositoryResponse{Access: repo.Access, URL: repo.URL, RequestedRef: repo.RequestedRef, Revision: repo.Revision}
	}
	return view
}

func writeDurablePage[T any](w http.ResponseWriter, r *http.Request, items []T) {
	offset, limit := 0, 100
	query := r.URL.Query()
	for _, key := range []string{"offset", "limit"} {
		values, exists := query[key]
		if !exists {
			continue
		}
		if len(values) != 1 {
			writeError(w, http.StatusBadRequest, "invalid_page")
			return
		}
		value, err := strconv.Atoi(values[0])
		if err != nil || value < 0 || (key == "limit" && (value == 0 || value > 1000)) {
			writeError(w, http.StatusBadRequest, "invalid_page")
			return
		}
		if key == "offset" {
			offset = value
		} else {
			limit = value
		}
	}
	start := min(offset, len(items))
	end := start + min(limit, len(items)-start)
	var next *int
	if end < len(items) {
		next = &end
	}
	page := struct {
		Items      []T  `json:"items"`
		Offset     int  `json:"offset"`
		NextOffset *int `json:"next_offset"`
	}{Items: append([]T{}, items[start:end]...), Offset: offset, NextOffset: next}
	writeJSON(w, http.StatusOK, page)
}

// retainedCleanupState keeps logical closure distinct from retained resources.
func retainedCleanupState(record workflow.Record) string {
	for _, member := range record.Members {
		if member.ResourcesRetained {
			return "retained"
		}
		for _, prior := range member.PriorExecutions {
			if prior.ResourcesRetained {
				return "retained"
			}
		}
	}
	if record.State == "closed" {
		return "complete"
	}
	if record.StopRequested {
		return "pending"
	}
	return "not_requested"
}
