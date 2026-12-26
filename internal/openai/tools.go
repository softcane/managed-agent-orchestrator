package openai

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"reflect"
	"strings"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

func mergedTools(saved []json.RawMessage, definitions []task.ToolDefinition) ([]json.RawMessage, error) {
	existing := make(map[string]bool, len(saved))
	merged := make([]json.RawMessage, 0, len(saved)+len(definitions))
	for _, tool := range saved {
		var metadata struct {
			Type string `json:"type"`
			Name string `json:"name"`
		}
		if json.Unmarshal(tool, &metadata) != nil || metadata.Type == "" {
			return nil, fmt.Errorf("%w: invalid saved OpenAI tool", task.ErrUnknown)
		}
		if task.RetiredExternalTool(metadata.Name) {
			continue
		}
		merged = append(merged, tool)
		if metadata.Type == "function" {
			existing[metadata.Name] = true
		}
	}
	for _, tool := range definitions {
		if existing[tool.Name] {
			return nil, fmt.Errorf("%w: saved OpenAI agent has a reserved workflow function", task.ErrConflict)
		}
		wire := struct {
			Type        string          `json:"type"`
			Name        string          `json:"name"`
			Description string          `json:"description"`
			Parameters  json.RawMessage `json:"parameters"`
		}{Type: "function", Name: tool.Name, Description: tool.Description, Parameters: json.RawMessage(tool.Schema)}
		raw, err := json.Marshal(wire)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid OpenAI workflow function definition", task.ErrInvalid)
		}
		merged = append(merged, raw)
	}
	return merged, nil
}

func initialInput(req task.CreateRequest) string {
	return "Assignment:\n" + req.Text +
		"\n\nUse the workflow functions for orchestration. Submit terminal evidence with workflow_result."
}

// ListCalls returns currently required calls from verified root turns.
func (c *Client) ListCalls(ctx context.Context, req task.CreateRequest, sessionID string) ([]task.ToolCall, error) {
	session, err := c.getSession(ctx, req, sessionID)
	if err != nil {
		return nil, err
	}
	var required []itemResource
	for _, action := range session.RequiredActions {
		if action.Type == functionCall {
			required = append(required, action)
		}
	}
	if len(required) == 0 {
		return nil, nil
	}
	ctx, complete := task.WithHistoryOperation(ctx)
	calls := make([]task.ToolCall, 0, len(required))
	itemsByTurn := make(map[string][]itemResource)
	seen := make(map[[2]string]bool)
	for _, action := range required {
		if action.SubagentID != "" {
			continue
		}
		call := toolCall(action)
		if err := validateCall(call); err != nil {
			return nil, err
		}
		key := [2]string{call.TurnID, call.ID}
		if seen[key] {
			return nil, fmt.Errorf("%w: duplicate OpenAI required function", task.ErrUnknown)
		}
		seen[key] = true
		items, cached := itemsByTurn[action.TurnID]
		if !cached {
			items, err = c.listTurnItems(c.historyContext(ctx, req, "list-calls", sessionID, action.TurnID), sessionID, action.TurnID)
			if err != nil {
				return nil, err
			}
			if err := c.verifyRootTurn(ctx, sessionID, action.TurnID); err != nil {
				return nil, err
			}
			itemsByTurn[action.TurnID] = items
		}
		if err := validateHistoryCall(items, call); err != nil {
			return nil, err
		}
		calls = append(calls, call)
	}
	if err := complete(); err != nil {
		return nil, err
	}
	return calls, nil
}

func findCall(items []itemResource, callID, turnID string) (itemResource, error) {
	if !nativeID.MatchString(callID) || !nativeID.MatchString(turnID) {
		return itemResource{}, fmt.Errorf("%w: invalid OpenAI function identity", task.ErrUnknown)
	}
	var call itemResource
	for _, item := range items {
		if item.Type != functionCall || item.CallID != callID || item.TurnID != turnID {
			continue
		}
		if call.ID != "" || item.SubagentID != "" || !nativeID.MatchString(item.ID) ||
			item.Name == "" || !json.Valid(item.Arguments) {
			return itemResource{}, fmt.Errorf("%w: ambiguous OpenAI root function history", task.ErrUnknown)
		}
		call = item
	}
	return call, nil
}

func validateCall(call task.ToolCall) error {
	if !nativeID.MatchString(call.ID) || !nativeID.MatchString(call.TurnID) ||
		strings.TrimSpace(call.Name) == "" || !json.Valid([]byte(call.Arguments)) {
		return fmt.Errorf("%w: invalid OpenAI function call", task.ErrUnknown)
	}
	return nil
}

func validateHistoryCall(items []itemResource, call task.ToolCall) error {
	item, err := findCall(items, call.ID, call.TurnID)
	if err != nil {
		return err
	}
	if item.ID != "" && !sameCall(item, call) {
		return fmt.Errorf("%w: OpenAI function history differs from the required action", task.ErrUnknown)
	}
	return nil
}

func (s sessionResource) pendingCall(call task.ToolCall) (bool, error) {
	found := false
	for _, action := range s.RequiredActions {
		if action.Type != functionCall || action.CallID != call.ID || action.TurnID != call.TurnID {
			continue
		}
		if found || action.SubagentID != "" || !sameCall(action, call) {
			return false, fmt.Errorf("%w: OpenAI pending function identity changed", task.ErrUnknown)
		}
		found = true
	}
	return found, nil
}

func toolCall(item itemResource) task.ToolCall {
	return task.ToolCall{ID: item.CallID, TurnID: item.TurnID, Name: item.Name, Arguments: string(item.Arguments)}
}

func sameCall(item itemResource, call task.ToolCall) bool {
	return item.CallID == call.ID && item.TurnID == call.TurnID && item.Name == call.Name &&
		sameArguments(item.Arguments, json.RawMessage(call.Arguments))
}

func sameArguments(left, right []byte) bool {
	if len(left) != 0 && bytes.Equal(left, right) {
		return true
	}
	if !json.Valid(left) || !json.Valid(right) {
		return false
	}
	var l, r any
	lDecoder, rDecoder := json.NewDecoder(bytes.NewReader(left)), json.NewDecoder(bytes.NewReader(right))
	lDecoder.UseNumber()
	rDecoder.UseNumber()
	return lDecoder.Decode(&l) == nil && rDecoder.Decode(&r) == nil && reflect.DeepEqual(l, r)
}

// SubmitReply sends one keyed reply for a verified root-session function.
func (c *Client) SubmitReply(ctx context.Context, req task.CreateRequest, sessionID string, reply task.ToolReply) error {
	session, err := c.getSession(ctx, req, sessionID)
	if err != nil {
		return task.MutationNotDispatched(err)
	}
	if err := c.verifyReplyDispatch(ctx, session, reply); err != nil {
		return task.MutationNotDispatched(err)
	}
	success := !reply.IsError
	event := inputEvent{Type: toolResultEvent, CallID: reply.Call.ID, TurnID: reply.Call.TurnID, Success: &success}
	if reply.IsError {
		if reply.Content == "" {
			return task.MutationNotDispatched(fmt.Errorf("%w: empty OpenAI function error", task.ErrInvalid))
		}
		event.Error = reply.Content
	} else {
		event.Output = &reply.Content
	}
	key := eventKey(sessionID, "reply", reply.Call.TurnID+"\x00"+reply.Call.ID)
	return c.sendEvent(ctx, sessionID, key, event)
}

func (c *Client) verifyReplyDispatch(ctx context.Context, session sessionResource, reply task.ToolReply) error {
	// HasReply already checked complete historical evidence before the
	// caller persisted its dispatch intent. Require the exact current
	// pending action and independently verified root turn again.
	if err := validateCall(reply.Call); err != nil {
		return err
	}
	pending, err := session.pendingCall(reply.Call)
	if err != nil {
		return err
	}
	if !pending {
		return fmt.Errorf("%w: OpenAI call no longer requires the durable reply", task.ErrUnknown)
	}
	return c.verifyRootTurn(ctx, session.ID, reply.Call.TurnID)
}

func confirmedReply(items []itemResource, reply task.ToolReply) (bool, error) {
	found := false
	for _, item := range items {
		if item.Type != functionOutput || item.CallID != reply.Call.ID || item.TurnID != reply.Call.TurnID {
			continue
		}
		if item.Status == "in_progress" {
			continue
		}
		text, decoded := outputText(item.Output)
		matches := !reply.IsError && item.Status == "completed" && decoded && text == reply.Content && item.Error == ""
		matchesError := reply.IsError && item.Status == "failed" && item.Error == reply.Content
		if found || !nativeID.MatchString(item.ID) || item.SubagentID != "" || (!matches && !matchesError) {
			return false, fmt.Errorf("%w: OpenAI function response differs from durable reply", task.ErrUnknown)
		}
		found = true
	}
	return found, nil
}

// HasReply reads durable matching output for a verified root-session function.
func (c *Client) HasReply(ctx context.Context, req task.CreateRequest, sessionID string, reply task.ToolReply) (bool, error) {
	session, err := c.getSession(ctx, req, sessionID)
	if err != nil {
		return false, err
	}
	items, err := c.replyHistory(c.historyContext(ctx, req, "reply", sessionID, reply.Call.TurnID, reply.Call.ID), session, reply.Call)
	if err != nil {
		return false, err
	}
	return confirmedReply(items, reply)
}

func (c *Client) replyHistory(ctx context.Context, session sessionResource, call task.ToolCall) ([]itemResource, error) {
	if err := validateCall(call); err != nil {
		return nil, err
	}
	if _, err := session.pendingCall(call); err != nil {
		return nil, err
	}
	items, err := c.listTurnItems(ctx, session.ID, call.TurnID)
	if err != nil {
		return nil, err
	}
	if err := c.verifyRootTurn(ctx, session.ID, call.TurnID); err != nil {
		return nil, err
	}
	if err := validateHistoryCall(items, call); err != nil {
		return nil, err
	}
	return items, nil
}

func messageContent(sessionID string, delivery task.Message) (key, content string, err error) {
	if !nativeID.MatchString(delivery.ID) || strings.TrimSpace(delivery.Text) == "" {
		return "", "", fmt.Errorf("%w: OpenAI delivery needs stable identity and text", task.ErrInvalid)
	}
	key = eventKey(sessionID, "user-message", delivery.ID)
	return key, keyedMessage(key, delivery.Text), nil
}

// SendMessage submits the exact, keyed message. HTTP acceptance is not a receipt.
func (c *Client) SendMessage(ctx context.Context, req task.CreateRequest, sessionID string, delivery task.Message) error {
	key, text, err := messageContent(sessionID, delivery)
	if err != nil {
		return task.MutationNotDispatched(err)
	}
	if _, err := c.getSession(ctx, req, sessionID); err != nil {
		return task.MutationNotDispatched(err)
	}
	if err := task.CheckMessageDispatch(ctx); err != nil {
		return task.MutationNotDispatched(err)
	}
	return c.sendEvent(ctx, sessionID, key, inputEvent{Type: userMessageEvent, Input: []message{inputMessage(text)}})
}

// HasMessage verifies the exact user message and its delivery marker in provider history.
func (c *Client) HasMessage(ctx context.Context, req task.CreateRequest, sessionID string, delivery task.Message) (bool, error) {
	if _, err := c.getSession(ctx, req, sessionID); err != nil {
		return false, err
	}
	key, text, err := messageContent(sessionID, delivery)
	if err != nil {
		return false, err
	}
	found := false
	marker := keyedMessage(key, "")
	path := sessionsPath + "/" + sessionID + "/items"
	err = walkPages(c.historyContext(ctx, req, "message", sessionID, key), c, path, url.Values{"order": {"desc"}}, func(items []itemResource) (bool, error) {
		for _, item := range items {
			if item.Type != "message" || item.Role != "user" || len(item.Content) == 0 ||
				item.Content[0].Type != "input_text" || !strings.HasPrefix(item.Content[0].Text, marker) {
				continue
			}
			if len(item.Content) != 1 || item.Content[0].Text != text ||
				!nativeID.MatchString(item.ID) || item.SubagentID != "" {
				return false, fmt.Errorf("%w: unverified OpenAI message delivery", task.ErrUnknown)
			}
			if err := c.verifyRootTurn(ctx, sessionID, item.TurnID); err != nil {
				return false, err
			}
			found = true
			return true, nil
		}
		return false, nil
	})
	return found, err
}
