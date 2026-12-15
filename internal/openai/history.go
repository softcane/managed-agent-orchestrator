package openai

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

const (
	userMessageEvent = "agent.session.input.message"
	toolResultEvent  = "agent.session.input.tool_result"
	cancelEvent      = "agent.session.input.cancel"
)

func (c *Client) listItems(ctx context.Context, sessionID string) ([]itemResource, error) {
	return listPages[itemResource](ctx, c, sessionsPath+"/"+sessionID+"/items", url.Values{"order": {"asc"}})
}

func (c *Client) listTurnItems(ctx context.Context, sessionID, turnID string) ([]itemResource, error) {
	if !nativeID.MatchString(turnID) {
		return nil, fmt.Errorf("%w: invalid OpenAI turn identity", task.ErrUnknown)
	}
	path := sessionsPath + "/" + sessionID + "/turns/" + turnID + "/items"
	items, err := listPages[itemResource](ctx, c, path, url.Values{"order": {"asc"}})
	if errors.Is(err, task.ErrNotFound) {
		// Older servers may not implement the root-turn route. The caller
		// already verified the session and must still verify the exact turn.
		return c.listItems(ctx, sessionID)
	}
	return items, err
}

func (c *Client) listTurns(ctx context.Context, sessionID string) ([]turnResource, error) {
	turns, err := listPages[turnResource](ctx, c, sessionsPath+"/"+sessionID+"/turns", url.Values{"order": {"asc"}})
	if err != nil {
		return nil, err
	}
	for _, turn := range turns {
		if !nativeID.MatchString(turn.ID) || turn.SessionID != sessionID || turn.SubagentID != "" {
			return nil, fmt.Errorf("%w: unexpected OpenAI root turn evidence", task.ErrUnknown)
		}
	}
	return turns, nil
}

func (c *Client) hasStartedTurn(ctx context.Context, sessionID string) (bool, error) {
	started := false
	path := sessionsPath + "/" + sessionID + "/turns"
	err := walkPages(ctx, c, path, url.Values{"order": {"asc"}}, func(turns []turnResource) (bool, error) {
		for _, turn := range turns {
			if !nativeID.MatchString(turn.ID) || turn.SessionID != sessionID || turn.SubagentID != "" {
				return false, fmt.Errorf("%w: unexpected OpenAI root turn evidence", task.ErrUnknown)
			}
			started = started || turn.StartedAt > 0
		}
		return started, nil
	})
	return started, err
}

func (c *Client) verifyRootTurn(ctx context.Context, sessionID, turnID string) error {
	if !nativeID.MatchString(turnID) {
		return fmt.Errorf("%w: invalid OpenAI turn identity", task.ErrInvalid)
	}
	var turn turnResource
	path := sessionsPath + "/" + sessionID + "/turns/" + turnID
	if err := c.request(ctx, "read root turn", http.MethodGet, path, nil, nil, "", &turn); err != nil {
		return err
	}
	if turn.ID != turnID || turn.SessionID != sessionID || turn.SubagentID != "" {
		return fmt.Errorf("%w: unexpected OpenAI root turn identity", task.ErrUnknown)
	}
	return nil
}

func eventKey(sessionID, operation, token string) string {
	sum := sha256.Sum256([]byte(sessionID + "\x00" + operation + "\x00" + token))
	return hex.EncodeToString(sum[:])
}

func keyedMessage(key, text string) string {
	return "[Orchestrator message " + key + "]\n" + text
}

func inputMessage(text string) message {
	return message{Type: "message", Role: "user", Content: []textBlock{{Type: "input_text", Text: text}}}
}

func outputText(output json.RawMessage) (string, bool) {
	var text *string
	if json.Unmarshal(output, &text) == nil && text != nil {
		return *text, true
	}
	var blocks []textBlock
	if json.Unmarshal(output, &blocks) == nil && len(blocks) == 1 && blocks[0].Type == "input_text" {
		return blocks[0].Text, true
	}
	return "", false
}
