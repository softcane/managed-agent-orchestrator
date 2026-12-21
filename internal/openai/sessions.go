package openai

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"strings"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

const (
	taskMetadata      = "orchestrator_task"
	namespaceMetadata = "orchestrator_namespace"
	parentMetadata    = "orchestrator_parent"
	bindingMetadata   = "orchestrator_binding"
)

type sessionRequest struct {
	AgentID     string              `json:"agent_id"`
	Environment environmentResource `json:"environment"`
	Input       string              `json:"input"`
	Metadata    map[string]string   `json:"metadata"`
	Agent       agentOverrides      `json:"agent"`
	Review      string              `json:"review,omitempty"`
}

type agentOverrides struct {
	Instructions string            `json:"instructions,omitempty"`
	Tools        []json.RawMessage `json:"tools"`
	Model        string            `json:"model,omitempty"`
	ServiceTier  string            `json:"service_tier,omitempty"`
	Reasoning    json.RawMessage   `json:"reasoning,omitempty"`
	Text         json.RawMessage   `json:"text,omitempty"`
	Compaction   json.RawMessage   `json:"compaction,omitempty"`
	Experimental json.RawMessage   `json:"experimental,omitempty"`
	MultiAgent   *multiAgentPolicy `json:"multi_agent,omitempty"`
}

type multiAgentPolicy struct {
	Enabled                bool  `json:"enabled"`
	MaxConcurrentSubagents int64 `json:"max_concurrent_subagents,omitempty"`
}

// ValidateBinding checks provider account identity and the supported session policy.
func (c *Client) ValidateBinding(binding task.Binding) error {
	if binding.TimeoutSeconds != 0 {
		return fmt.Errorf("%w: removed session timeout", task.ErrInvalid)
	}
	if binding.Provider != providerName || binding.Account != c.account ||
		(binding.RuntimeScope != "" && binding.RuntimeScope != c.runtimeScope) ||
		!nativeID.MatchString(binding.AgentID) || binding.AgentVersion != 0 || binding.BudgetUSDCents != 0 {
		return fmt.Errorf("%w: OpenAI binding or native cost policy is unsupported", task.ErrInvalid)
	}
	if binding.Review != "" && binding.Review != "none" && binding.Review != "auto_review" {
		return fmt.Errorf("%w: unsupported OpenAI action review", task.ErrInvalid)
	}
	switch binding.Mode {
	case task.Hosted:
		if nativeID.MatchString(binding.EnvironmentID) &&
			(binding.ContainerSize == "" || binding.ContainerSize == "small" ||
				binding.ContainerSize == "medium" || binding.ContainerSize == "large") {
			return nil
		}
	case task.SelfHosted:
		if binding.ContainerSize == "" && (binding.WorkingDirectory == "" ||
			path.IsAbs(binding.WorkingDirectory) && path.Clean(binding.WorkingDirectory) == binding.WorkingDirectory) {
			return nil
		}
	}
	return fmt.Errorf("%w: OpenAI hosted template or self-hosted environment policy is invalid", task.ErrInvalid)
}

// Verify checks access to reusable resources and pins the observed saved tool list.
func (c *Client) Verify(ctx context.Context, binding task.Binding) (task.Binding, error) {
	if err := c.ValidateBinding(binding); err != nil {
		return task.Binding{}, err
	}
	agent, err := c.getAgent(ctx, binding.AgentID)
	if err != nil {
		return task.Binding{}, err
	}
	if binding.Mode == task.Hosted {
		if err := c.verifyTemplate(ctx, binding.EnvironmentID); err != nil {
			return task.Binding{}, err
		}
	}
	binding.RuntimeScope = c.runtimeScope
	binding.ProviderConfig, err = snapshot(agent)
	return binding, err
}

func snapshot(agent agentResource) (string, error) {
	raw, err := json.Marshal(agent)
	if err != nil {
		return "", fmt.Errorf("%w: invalid saved OpenAI agent settings", task.ErrUnknown)
	}
	// Normalize map ordering without discarding the precision of JSON numbers.
	var value any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&value); err != nil {
		return "", fmt.Errorf("%w: invalid saved OpenAI agent settings", task.ErrUnknown)
	}
	canonical, err := json.Marshal(value)
	if err != nil {
		return "", fmt.Errorf("%w: invalid saved OpenAI agent settings", task.ErrUnknown)
	}
	return string(canonical), nil
}

func (c *Client) validateRequest(req task.CreateRequest) error {
	if err := c.ValidateBinding(req.Workflow.Binding); err != nil {
		return err
	}
	binding := req.Workflow.Binding
	if binding.RuntimeScope != c.runtimeScope || binding.ProviderConfig == "" ||
		req.TaskID == "" || len(req.TaskID) > 512 || req.Namespace == "" || len(req.Namespace) > 512 ||
		len(req.ParentTaskID) > 512 {
		return fmt.Errorf("%w: incomplete OpenAI session ownership", task.ErrInvalid)
	}
	return nil
}

func sessionMetadata(req task.CreateRequest) map[string]string {
	binding := req.Workflow.Binding
	fingerprint := eventKey(binding.AgentID, binding.Mode, binding.EnvironmentID+"\x00"+binding.RuntimeScope+"\x00"+binding.ProviderConfig)
	metadata := map[string]string{
		taskMetadata: req.TaskID, namespaceMetadata: req.Namespace, bindingMetadata: fingerprint,
	}
	if req.ParentTaskID != "" {
		metadata[parentMetadata] = req.ParentTaskID
	}
	return metadata
}

func (s sessionResource) matches(req task.CreateRequest) bool {
	binding := req.Workflow.Binding
	if s.Object != sessionObject || !nativeID.MatchString(s.ID) || s.Agent.ID != binding.AgentID {
		return false
	}
	for key, value := range sessionMetadata(req) {
		if s.Metadata[key] != value {
			return false
		}
	}
	if s.Metadata[parentMetadata] != req.ParentTaskID {
		return false
	}
	review := s.Review
	if review == "" {
		review = "none"
	}
	if binding.Review != "" && binding.Review != review {
		return false
	}
	switch binding.Mode {
	case task.Hosted:
		return s.Environment.Type == hostedEnvironment && nativeID.MatchString(s.Environment.ID) &&
			(s.Environment.TemplateID == "" || s.Environment.TemplateID == binding.EnvironmentID)
	case task.SelfHosted:
		if s.Environment.Type != selfHostedEnvironment || !nativeID.MatchString(s.Environment.ID) ||
			!validRemote(s.Environment.RemoteURL) {
			return false
		}
		return binding.WorkingDirectory == "" || s.Environment.WorkspaceDirectory == binding.WorkingDirectory
	default:
		return false
	}
}

func validRemote(raw string) bool {
	u, err := url.Parse(raw)
	return err == nil && (u.Scheme == "https" || u.Scheme == "wss") && u.Hostname() != "" && u.User == nil && u.Fragment == ""
}

func (s sessionResource) session() task.Session {
	return task.Session{ID: s.ID, EnvironmentID: s.Environment.ID, RemoteURL: s.Environment.RemoteURL}
}

// Create opens a session using the reusable agent and its existing tool set.
func (c *Client) Create(ctx context.Context, req task.CreateRequest) (task.Session, error) {
	if err := c.validateRequest(req); err != nil {
		return task.Session{}, creationFailed("validate_request", "invalid_binding", 0, err)
	}
	if strings.TrimSpace(req.Text) == "" {
		return task.Session{}, creationFailed("validate_request", "missing_input", 0, task.ErrInvalid)
	}
	binding := req.Workflow.Binding
	current, err := c.getAgent(ctx, binding.AgentID)
	if err != nil {
		return task.Session{}, creationFailed("read_agent", "agent_readback_unverified", 0, err)
	}
	observed, err := snapshot(current)
	if err != nil {
		return task.Session{}, creationFailed("prepare_request", "invalid_saved_settings", 0, err)
	}
	// The API appends instructions to the reusable agent and provides no
	// immutable version. Compare the current observable configuration first.
	if observed != binding.ProviderConfig {
		return task.Session{}, creationFailed("prepare_request", "saved_agent_changed", 0, task.ErrConflict)
	}
	var accepted agentResource
	if json.Unmarshal([]byte(binding.ProviderConfig), &accepted) != nil {
		return task.Session{}, creationFailed("prepare_request", "invalid_saved_settings", 0, task.ErrUnknown)
	}
	override := accepted.agentOverrides

	override.Instructions = accepted.Instructions + "\n\n" + task.TeamInstructions(req.Workflow)
	if len(override.Instructions) > 1<<20 {
		return task.Session{}, creationFailed("prepare_request", "instructions_too_long", 0, task.ErrInvalid)
	}

	override.Tools, err = mergedTools(override.Tools, task.TeamTools())
	if err != nil {
		return task.Session{}, creationFailed("prepare_request", "invalid_tools", 0, err)
	}
	environment := environmentResource{Type: hostedEnvironment, TemplateID: binding.EnvironmentID, ContainerSize: binding.ContainerSize}
	if binding.Mode == task.SelfHosted {
		environment = environmentResource{Type: selfHostedEnvironment, WorkspaceDirectory: binding.WorkingDirectory}
	}
	body := sessionRequest{
		AgentID: binding.AgentID, Environment: environment, Review: binding.Review,
		Input: initialInput(req), Metadata: sessionMetadata(req), Agent: override,
	}
	var session sessionResource
	status, err := c.requestWithStatus(ctx, "create session", http.MethodPost, sessionsPath, nil, body, "", &session)
	if err != nil {
		return task.Session{}, creationFailed("dispatch", "transport_error", status, err)
	}
	if !session.matches(req) {
		return task.Session{}, creationFailed("verify_response", "ownership_unverified", status, task.ErrUnknown)
	}
	return session.session(), nil
}

// Find recovers only a unique independently verified native session.
func (c *Client) Find(ctx context.Context, req task.CreateRequest) (task.Session, bool, error) {
	if err := c.validateRequest(req); err != nil {
		return task.Session{}, false, err
	}
	query := url.Values{"agent_id": {req.Workflow.Binding.AgentID}, "order": {"asc"}}
	for key, value := range sessionMetadata(req) {
		query.Set("metadata["+key+"]", value)
	}
	ctx, complete := task.WithHistoryOperation(ctx)
	sessions, err := listPages[sessionResource](c.historyContext(ctx, req, "find"), c, sessionsPath, query)
	if err != nil {
		return task.Session{}, false, err
	}
	var found task.Session
	for _, listed := range sessions {
		if !listed.matches(req) || found.ID != "" {
			return task.Session{}, false, fmt.Errorf("%w: ambiguous OpenAI session lookup", task.ErrUnknown)
		}
		verified, err := c.getSession(ctx, req, listed.ID)
		if err != nil {
			return task.Session{}, false, err
		}
		found = verified.session()
	}
	return found, found.ID != "", complete()
}

func (c *Client) getSession(ctx context.Context, req task.CreateRequest, id string) (sessionResource, error) {
	if err := c.validateRequest(req); err != nil {
		return sessionResource{}, err
	}
	if !nativeID.MatchString(id) {
		return sessionResource{}, fmt.Errorf("%w: OpenAI session ID", task.ErrInvalid)
	}
	var session sessionResource
	if err := c.request(ctx, "read session", http.MethodGet, sessionsPath+"/"+id, nil, nil, "", &session); err != nil {
		return sessionResource{}, err
	}
	if session.ID != id || !session.matches(req) {
		return sessionResource{}, fmt.Errorf("%w: OpenAI session readback did not verify ownership", task.ErrUnknown)
	}
	return session, nil
}

// Close cancels active execution and checks public API absence after deletion.
func (c *Client) Close(ctx context.Context, req task.CreateRequest, sessionID string) error {
	session, err := c.getSession(ctx, req, sessionID)
	if errors.Is(err, task.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	switch session.Status {
	case "in_progress", "requires_action":
		cancelled, err := c.cancelTurn(ctx, sessionID)
		if err != nil {
			return err
		}
		if !cancelled && session.waitingForExecutor() {
			// Input can be waiting for a connection before a public turn exists.
			return c.deleteSession(ctx, req, sessionID)
		}
		return fmt.Errorf("%w: waiting for OpenAI cancellation readback", task.ErrUnavailable)
	case "idle", "failed":
		return c.deleteSession(ctx, req, sessionID)
	default:
		return fmt.Errorf("%w: unsupported OpenAI session cleanup state", task.ErrUnknown)
	}
}

func (s sessionResource) waitingForExecutor() bool {
	if s.Status != "requires_action" || s.Environment.Type != selfHostedEnvironment || len(s.RequiredActions) == 0 {
		return false
	}
	for _, action := range s.RequiredActions {
		if action.Type != "environment_connection" {
			return false
		}
	}
	return true
}

func (c *Client) deleteSession(ctx context.Context, req task.CreateRequest, sessionID string) error {
	deleteErr := c.request(ctx, "delete session", http.MethodDelete, sessionsPath+"/"+sessionID, nil, nil, "", nil)
	_, verifyErr := c.getSession(ctx, req, sessionID)
	if errors.Is(verifyErr, task.ErrNotFound) {
		return nil
	}
	if verifyErr != nil {
		return verifyErr
	}
	if deleteErr != nil && !errors.Is(deleteErr, task.ErrNotFound) {
		return deleteErr
	}
	return fmt.Errorf("%w: waiting for OpenAI deletion readback", task.ErrUnavailable)
}

func (c *Client) cancelTurn(ctx context.Context, sessionID string) (bool, error) {
	turns, err := c.listTurns(ctx, sessionID)
	if err != nil {
		return false, err
	}
	for i := len(turns) - 1; i >= 0; i-- {
		turn := turns[i]
		if turn.Status != "queued" && turn.Status != "in_progress" && turn.Status != "waiting" {
			continue
		}
		err := c.sendEvent(ctx, sessionID, eventKey(sessionID, "cancel", turn.ID), inputEvent{Type: cancelEvent})
		if err != nil && !errors.Is(err, task.ErrUnknown) {
			return false, err
		}
		return true, nil
	}
	return false, nil
}

// Claim is unused by OpenAI, whose sessions own their execution environment.
func (c *Client) Claim(context.Context, task.Binding) (task.Claim, bool, error) {
	return task.Claim{}, false, fmt.Errorf("%w: OpenAI session has no work queue", task.ErrInvalid)
}

// Acknowledge is unused by OpenAI.
func (c *Client) Acknowledge(context.Context, task.Binding, task.Claim) error {
	return fmt.Errorf("%w: OpenAI session has no queued work to acknowledge", task.ErrInvalid)
}

// StopWork is unused by OpenAI.
func (c *Client) StopWork(context.Context, task.Binding, task.Claim) error {
	return fmt.Errorf("%w: OpenAI session has no queued work to stop", task.ErrInvalid)
}
