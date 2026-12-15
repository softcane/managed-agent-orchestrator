package anthropic

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

const (
	resultTool         = "workflow_result"
	sessionsPath       = "/v1/sessions"
	taskMetadata       = "managed_orchestrator_task_id"
	namespaceMetadata  = "managed_orchestrator_namespace"
	parentTaskMetadata = "managed_orchestrator_parent_task_id"
)

type agentResource struct {
	ID         string            `json:"id"`
	Type       string            `json:"type"`
	Version    int64             `json:"version"`
	ArchivedAt string            `json:"archived_at"`
	Tools      []json.RawMessage `json:"tools"`
	System     json.RawMessage   `json:"system"`
}

type agentTool struct {
	Type        string `json:"type"`
	Name        string `json:"name"`
	InputSchema struct {
		Type       string   `json:"type"`
		Required   []string `json:"required"`
		Properties map[string]struct {
			Type string `json:"type"`
		} `json:"properties"`
	} `json:"input_schema"`
}

type environmentResource struct {
	ID         string `json:"id"`
	Type       string `json:"type"`
	ArchivedAt string `json:"archived_at"`
	Config     struct {
		Type string `json:"type"`
	} `json:"config"`
}

// Verify reads the agent and environment and pins the agent version.
func (c *Client) Verify(ctx context.Context, binding task.Binding) (task.Binding, error) {
	if err := c.validateConfiguredBinding(binding); err != nil {
		return task.Binding{}, err
	}
	agent, err := c.getAgent(ctx, binding)
	if err != nil {
		return task.Binding{}, err
	}
	if binding.Mode == "" {
		if !agent.hasResultTool() {
			return task.Binding{}, fmt.Errorf("%w: anthropic agent must declare workflow_result with required string fields name, kind and content", task.ErrInvalid)
		}
	} else if _, err := mergeManagedTools(agent, workflowTools()); err != nil {
		return task.Binding{}, err
	}
	var environment environmentResource
	if err := c.request(ctx, "get environment", http.MethodGet, "/v1/environments/"+binding.EnvironmentID, nil, nil, &environment, ""); err != nil {
		return task.Binding{}, err
	}
	expectedType := "self_hosted"
	if binding.Mode == task.Hosted {
		expectedType = "cloud"
	}
	if environment.Type != "environment" || environment.ID != binding.EnvironmentID ||
		environment.ArchivedAt != "" || environment.Config.Type != expectedType {
		return task.Binding{}, fmt.Errorf("%w: anthropic environment does not match the accepted compute mode", task.ErrInvalid)
	}
	binding.AgentVersion = agent.Version
	binding.RuntimeScope = c.bindingScope(binding)
	if task.IsSelfHosted(binding) {
		binding.QueueScope = c.queueScope(binding.EnvironmentID)
	}
	return binding, nil
}

func (c *Client) getAgent(ctx context.Context, binding task.Binding) (agentResource, error) {
	agentQuery := url.Values{}
	if binding.AgentVersion > 0 {
		agentQuery.Set("version", strconv.FormatInt(binding.AgentVersion, 10))
	}
	var agent agentResource
	if err := c.request(ctx, "get agent", http.MethodGet, "/v1/agents/"+binding.AgentID, agentQuery, nil, &agent, ""); err != nil {
		return agentResource{}, err
	}
	if agent.Type != "agent" || agent.ID != binding.AgentID || agent.ArchivedAt != "" ||
		agent.Version < 1 || agent.Version > 1<<31-1 ||
		(binding.AgentVersion > 0 && binding.AgentVersion != agent.Version) {
		return agentResource{}, fmt.Errorf("%w: anthropic agent is unavailable or does not match the requested version", task.ErrInvalid)
	}
	return agent, nil
}

func (a agentResource) hasResultTool() bool {
	for _, raw := range a.Tools {
		var tool agentTool
		if json.Unmarshal(raw, &tool) != nil || tool.Type != "custom" || tool.Name != resultTool || tool.InputSchema.Type != "object" {
			continue
		}
		required := make(map[string]bool, len(tool.InputSchema.Required))
		for _, name := range tool.InputSchema.Required {
			required[name] = true
		}
		if len(required) != 3 {
			continue
		}
		valid := true
		for _, field := range []string{"name", "kind", "content"} {
			valid = valid && required[field] && tool.InputSchema.Properties[field].Type == "string"
		}
		if valid {
			return true
		}
	}
	return false
}

type agentReference struct {
	Type    string `json:"type"`
	ID      string `json:"id"`
	Version int64  `json:"version"`
}

type agentWithOverrides struct {
	agentReference
	Tools  []json.RawMessage `json:"tools"`
	System string            `json:"system"`
}

type sessionResource struct {
	ID            string            `json:"id"`
	Type          string            `json:"type"`
	EnvironmentID string            `json:"environment_id"`
	Status        string            `json:"status"`
	Metadata      map[string]string `json:"metadata"`
	Agent         agentReference    `json:"agent"`
}

type textBlock struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type eventRequest struct {
	ToolUseID       string      `json:"tool_use_id,omitempty"`
	Type            string      `json:"type"`
	Content         []textBlock `json:"content,omitempty"`
	CustomToolUseID string      `json:"custom_tool_use_id,omitempty"`
	IsError         *bool       `json:"is_error,omitempty"`
}

type page[T any] struct {
	Data     []T    `json:"data"`
	NextPage string `json:"next_page"`
}

func (c *Client) validateCreate(req task.CreateRequest) error {
	if err := c.ValidateBinding(req.Workflow.Binding); err != nil {
		return err
	}
	if req.Workflow.Binding.AgentVersion == 0 || req.TaskID == "" || len(req.TaskID) > 512 ||
		req.Namespace == "" || len(req.Namespace) > 512 || len(req.ParentTaskID) > 512 || strings.TrimSpace(req.Text) == "" {
		return fmt.Errorf("%w: incomplete anthropic session request", task.ErrInvalid)
	}
	outputs := task.Outputs(req.Workflow)

	for name, kind := range outputs {
		supportedKind := kind == "json" || kind == "text" || (kind == "patch")
		if name == "" || !supportedKind {
			return fmt.Errorf("%w: invalid anthropic session output declaration", task.ErrInvalid)
		}
	}
	return nil
}

func sessionMetadata(req task.CreateRequest) map[string]string {
	metadata := map[string]string{taskMetadata: req.TaskID, namespaceMetadata: req.Namespace}
	if req.ParentTaskID != "" {
		metadata[parentTaskMetadata] = req.ParentTaskID
	}
	return metadata
}

func (s sessionResource) matches(req task.CreateRequest) bool {
	binding := req.Workflow.Binding
	return s.Type == "session" && nativeID.MatchString(s.ID) && s.EnvironmentID == binding.EnvironmentID &&
		s.Agent.ID == binding.AgentID && s.Agent.Version == binding.AgentVersion &&
		s.Metadata[taskMetadata] == req.TaskID && s.Metadata[namespaceMetadata] == req.Namespace &&
		s.Metadata[parentTaskMetadata] == req.ParentTaskID
}

// Create starts one session with its initial message and recovery metadata.
func (c *Client) Create(ctx context.Context, req task.CreateRequest) (task.Session, error) {
	if err := c.validateCreate(req); err != nil {
		return task.Session{}, err
	}
	binding := req.Workflow.Binding
	ref := agentReference{Type: "agent", ID: binding.AgentID, Version: binding.AgentVersion}
	var agent agentWithOverrides
	prompt := managedPrompt(req)

	saved, err := c.getAgent(ctx, binding)
	if err != nil {
		return task.Session{}, err
	}
	tools, err := mergeManagedTools(saved, workflowTools())
	if err != nil {
		return task.Session{}, err
	}
	system, err := composeTeamSystem(saved.System, task.TeamInstructions(req.Workflow))
	if err != nil {
		return task.Session{}, err
	}
	ref.Type = "agent_with_overrides"
	agent = agentWithOverrides{agentReference: ref, Tools: tools, System: system}

	body := struct {
		Agent         any               `json:"agent"`
		EnvironmentID string            `json:"environment_id"`
		InitialEvents []eventRequest    `json:"initial_events"`
		Metadata      map[string]string `json:"metadata"`
	}{
		Agent:         agent,
		EnvironmentID: binding.EnvironmentID,
		InitialEvents: []eventRequest{{Type: "user.message", Content: []textBlock{{Type: "text", Text: prompt}}}},
		Metadata:      sessionMetadata(req),
	}
	var session sessionResource
	if err := c.request(ctx, "create session", http.MethodPost, sessionsPath, nil, body, &session, ""); err != nil {
		return task.Session{}, err
	}
	if !session.matches(req) {
		return task.Session{}, fmt.Errorf("%w: anthropic create response did not verify session identity", task.ErrUnknown)
	}
	return task.Session{ID: session.ID, EnvironmentID: session.EnvironmentID}, nil
}

// Find recovers a session only when provider metadata and the pinned binding match.
func (c *Client) Find(ctx context.Context, req task.CreateRequest) (task.Session, bool, error) {
	if err := c.validateCreate(req); err != nil {
		return task.Session{}, false, err
	}
	query := url.Values{
		"agent_id":         {req.Workflow.Binding.AgentID},
		"agent_version":    {strconv.FormatInt(req.Workflow.Binding.AgentVersion, 10)},
		"include_archived": {"true"},
		"limit":            {"100"},
	}
	ctx = c.historyContext(ctx, req, "find")
	scan := task.HistoryScanForQuery(ctx, sessionsPath, query.Encode())
	found := ""
	seen := make(map[string]bool)
	for {
		var result page[sessionResource]
		cursor := query.Get("page")
		cached, err := scan.Load(ctx, cursor, &result)
		if err != nil {
			return task.Session{}, false, err
		}
		if !cached {
			if err := c.request(ctx, "list sessions", http.MethodGet, sessionsPath, query, nil, &result, ""); err != nil {
				return task.Session{}, false, err
			}
		}
		if result.Data == nil {
			return task.Session{}, false, fmt.Errorf("%w: missing anthropic session page data", task.ErrUnknown)
		}
		for _, session := range result.Data {
			if session.Metadata[taskMetadata] != req.TaskID || session.Metadata[namespaceMetadata] != req.Namespace ||
				session.Metadata[parentTaskMetadata] != req.ParentTaskID {
				continue
			}
			if !session.matches(req) || (found != "" && found != session.ID) {
				return task.Session{}, false, fmt.Errorf("%w: anthropic session recovery found conflicting ownership evidence", task.ErrUnknown)
			}
			found = session.ID
		}
		if result.NextPage == "" {
			if found != "" {
				if _, err := c.getSession(ctx, req, found); err != nil {
					return task.Session{}, false, err
				}
			}
			if err := scan.Complete(ctx); err != nil {
				return task.Session{}, false, err
			}
			if found == "" {
				return task.Session{}, false, nil
			}
			return task.Session{ID: found, EnvironmentID: req.Workflow.Binding.EnvironmentID}, true, nil
		}
		if len(result.NextPage) > 4096 || seen[result.NextPage] {
			break
		}
		if !cached {
			if err := scan.Save(ctx, cursor, result); err != nil {
				return task.Session{}, false, err
			}
		}
		seen[result.NextPage] = true
		query.Set("page", result.NextPage)
	}
	return task.Session{}, false, fmt.Errorf("%w: anthropic session recovery did not reach the end of history", task.ErrUnknown)
}

func (c *Client) getSession(ctx context.Context, req task.CreateRequest, sessionID string) (sessionResource, error) {
	if err := c.validateCreate(req); err != nil {
		return sessionResource{}, err
	}
	if !nativeID.MatchString(sessionID) {
		return sessionResource{}, fmt.Errorf("%w: invalid anthropic session identity", task.ErrInvalid)
	}
	var session sessionResource
	if err := c.request(ctx, "get session", http.MethodGet, sessionsPath+"/"+sessionID, nil, nil, &session, ""); err != nil {
		return sessionResource{}, err
	}
	if session.ID != sessionID || !session.matches(req) {
		return sessionResource{}, fmt.Errorf("%w: anthropic session response did not verify ownership", task.ErrUnknown)
	}
	return session, nil
}

// Close sends an interrupt if required and checks provider absence after deletion.
func (c *Client) Close(ctx context.Context, req task.CreateRequest, sessionID string) error {
	session, err := c.getSession(ctx, req, sessionID)
	if errors.Is(err, task.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	switch session.Status {
	case "running", "rescheduling":
		return c.interrupt(ctx, req, sessionID)
	case "idle", "terminated":
		return c.deleteSession(ctx, req, sessionID)
	default:
		return fmt.Errorf("%w: unrecognized anthropic session status", task.ErrUnknown)
	}
}

func (c *Client) interrupt(ctx context.Context, req task.CreateRequest, sessionID string) error {
	events, err := c.listEvents(ctx, req, sessionID, "user.interrupt", "user.message", "user.custom_tool_result", "session.status_running")
	if err != nil {
		return err
	}
	awaitingInterrupt := false
	for _, event := range events {
		switch event.Type {
		case "user.interrupt":
			awaitingInterrupt = true
		case "user.message", "user.custom_tool_result", "session.status_running":
			awaitingInterrupt = false
		}
	}
	if awaitingInterrupt {
		return fmt.Errorf("%w: awaiting anthropic session interrupt", task.ErrUnavailable)
	}
	_, err = c.sendEvent(ctx, sessionID, eventRequest{Type: "user.interrupt"})
	if err != nil {
		return err
	}
	return fmt.Errorf("%w: awaiting anthropic session interrupt", task.ErrUnavailable)
}

func (c *Client) deleteSession(ctx context.Context, req task.CreateRequest, sessionID string) error {
	deleteErr := c.request(ctx, "delete session", http.MethodDelete, sessionsPath+"/"+sessionID, nil, nil, nil, "")
	_, verifyErr := c.getSession(ctx, req, sessionID)
	if errors.Is(verifyErr, task.ErrNotFound) {
		return nil
	}
	if deleteErr != nil && !errors.Is(deleteErr, task.ErrNotFound) {
		return deleteErr
	}
	if verifyErr != nil {
		return fmt.Errorf("%w: anthropic session deletion could not be verified", task.ErrUnknown)
	}
	return fmt.Errorf("%w: awaiting anthropic session deletion", task.ErrUnavailable)
}
