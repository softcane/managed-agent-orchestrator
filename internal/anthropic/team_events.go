package anthropic

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

// ListCalls reads pending managed workflow calls from the owned root session.
func (c *Client) ListCalls(ctx context.Context, req task.CreateRequest, sessionID string) ([]task.ToolCall, error) {

	if _, err := c.getSession(ctx, req, sessionID); err != nil {
		return nil, err
	}
	events, err := c.listEvents(ctx, req, sessionID, "agent.custom_tool_use", "user.custom_tool_result")
	if err != nil {
		return nil, err
	}
	settled := make(map[string]bool)
	for _, event := range events {
		if event.Type == "user.custom_tool_result" && event.SessionThreadID == "" {
			if !nativeID.MatchString(event.ID) || !nativeID.MatchString(event.CustomToolUseID) {
				return nil, fmt.Errorf("%w: invalid anthropic workflow result identity", task.ErrUnknown)
			}
			settled[event.CustomToolUseID] = true
		}
	}
	var calls []task.ToolCall
	seen := make(map[string]task.ToolCall)
	for _, event := range events {
		if event.Type != "agent.custom_tool_use" || event.SessionThreadID != "" || settled[event.ID] ||
			!managedToolName(event.Name) {
			continue
		}
		if !nativeID.MatchString(event.ID) || !json.Valid(event.Input) {
			return nil, fmt.Errorf("%w: invalid anthropic workflow call identity or payload", task.ErrUnknown)
		}
		call := task.ToolCall{ID: event.ID, Name: event.Name, Arguments: string(event.Input)}
		if previous, ok := seen[call.ID]; ok {
			if previous != call {
				return nil, fmt.Errorf("%w: conflicting anthropic workflow call history", task.ErrUnknown)
			}
			continue
		}
		seen[call.ID] = call
		calls = append(calls, call)
	}
	return calls, nil
}

// SubmitReply returns one durable application tool result to the owned session.
func (c *Client) SubmitReply(ctx context.Context, req task.CreateRequest, sessionID string, reply task.ToolReply) error {
	if err := validateToolReply(reply); err != nil {
		return task.MutationNotDispatched(err)
	}
	calls, err := c.ListCalls(ctx, req, sessionID)
	if err != nil {
		return task.MutationNotDispatched(err)
	}
	for _, call := range calls {
		if call == reply.Call {
			return c.sendTextEvent(ctx, req, sessionID, "user.custom_tool_result", call.ID, reply.Content, reply.IsError)
		}
		if call.ID == reply.Call.ID {
			break
		}
	}
	return task.MutationNotDispatched(fmt.Errorf("%w: anthropic root session tool call could not be verified", task.ErrUnknown))
}

// HasReply checks the exact tool identity, reply payload, and error flag in history.
func (c *Client) HasReply(ctx context.Context, req task.CreateRequest, sessionID string, reply task.ToolReply) (bool, error) {
	if err := validateToolReply(reply); err != nil {
		return false, err
	}
	return c.hasTextEvent(ctx, req, sessionID, "user.custom_tool_result", reply.Call.ID, reply.Content, reply.IsError)
}

func validateToolReply(reply task.ToolReply) error {
	if !nativeID.MatchString(reply.Call.ID) ||
		!managedToolName(reply.Call.Name) || strings.TrimSpace(reply.Content) == "" {
		return fmt.Errorf("%w: invalid anthropic managed workflow reply", task.ErrInvalid)
	}
	return nil
}

// SendMessage submits caller-owned text with an exact recovery envelope.
func (c *Client) SendMessage(ctx context.Context, req task.CreateRequest, sessionID string, message task.Message) error {
	if err := validateMessage(message); err != nil {
		return task.MutationNotDispatched(err)
	}
	session, err := c.getSession(ctx, req, sessionID)
	if err != nil {
		return task.MutationNotDispatched(err)
	}
	if err := c.messageReadiness(ctx, req, session); err != nil {
		return task.MutationNotDispatched(err)
	}
	if err := task.CheckMessageDispatch(ctx); err != nil {
		return task.MutationNotDispatched(err)
	}
	return c.postTextEvent(ctx, sessionID, "user.message", "", task.MessageText(message), false)
}

// HasMessage verifies that the exact message envelope is present in native history.
func (c *Client) HasMessage(ctx context.Context, req task.CreateRequest, sessionID string, message task.Message) (bool, error) {
	if err := validateMessage(message); err != nil {
		return false, err
	}
	return c.hasTextEvent(ctx, req, sessionID, "user.message", "", task.MessageText(message), false)
}

func validateMessage(message task.Message) error {
	if !nativeID.MatchString(message.ID) || strings.TrimSpace(message.Text) == "" {
		return fmt.Errorf("%w: invalid anthropic managed workflow message", task.ErrInvalid)
	}
	return nil
}

func (c *Client) sendTextEvent(ctx context.Context, req task.CreateRequest, sessionID, kind, toolID, text string, isError bool) error {
	if _, err := c.getSession(ctx, req, sessionID); err != nil {
		if toolID != "" {
			return task.MutationNotDispatched(err)
		}
		return err
	}
	return c.postTextEvent(ctx, sessionID, kind, toolID, text, isError)
}

func (c *Client) postTextEvent(ctx context.Context, sessionID, kind, toolID, text string, isError bool) error {
	body := eventRequest{
		Type: kind, CustomToolUseID: toolID,
		Content: []textBlock{{Type: "text", Text: text}},
	}
	if toolID != "" {
		body.IsError = &isError
	}
	event, err := c.sendEvent(ctx, sessionID, body)
	if err != nil {
		return err
	}
	if !matchesTextEvent(event, kind, toolID, text, isError) {
		return fmt.Errorf("%w: anthropic event response did not preserve the submitted payload", task.ErrUnknown)
	}
	return nil
}

func (c *Client) hasTextEvent(ctx context.Context, req task.CreateRequest, sessionID, kind, toolID, text string, isError bool) (bool, error) {
	if _, err := c.getSession(ctx, req, sessionID); err != nil {
		return false, err
	}
	events, err := c.listEvents(ctx, req, sessionID, kind)
	if err != nil {
		return false, err
	}
	found := false
	messageMarker, _, _ := strings.Cut(text, "\n")
	for _, event := range events {
		if event.SessionThreadID != "" {
			continue
		}
		if matchesTextEvent(event, kind, toolID, text, isError) {
			found = true
			continue
		}
		if toolID != "" && event.CustomToolUseID == toolID {
			return false, fmt.Errorf("%w: conflicting anthropic tool reply", task.ErrUnknown)
		}
		if kind == "user.message" {
			var blocks []textBlock
			if json.Unmarshal(event.Content, &blocks) == nil && len(blocks) > 0 &&
				blocks[0].Type == "text" && strings.HasPrefix(blocks[0].Text, messageMarker+"\n") {
				return false, fmt.Errorf("%w: conflicting anthropic message receipt", task.ErrUnknown)
			}
		}
	}
	return found, nil
}

func matchesTextEvent(event eventResource, kind, toolID, text string, isError bool) bool {
	if event.Type != kind || event.SessionThreadID != "" || !nativeID.MatchString(event.ID) || event.CustomToolUseID != toolID || event.IsError != isError {
		return false
	}
	var blocks []textBlock
	return json.Unmarshal(event.Content, &blocks) == nil && len(blocks) == 1 &&
		blocks[0].Type == "text" && blocks[0].Text == text
}

var _ task.TeamRuntime = (*Client)(nil)
