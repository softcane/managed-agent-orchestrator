package openai

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

const (
	providerName          = "openai"
	hostedEnvironment     = "openai_hosted"
	selfHostedEnvironment = "self_hosted"
	functionCall          = "function_call"
	functionOutput        = "function_call_output"
	sessionObject         = "agent.session"
)

type agentResource struct {
	ID           string `json:"id"`
	Object       string `json:"object"`
	Instructions string `json:"instructions"`
	agentOverrides
}

type environmentResource struct {
	ID                 string `json:"id,omitempty"`
	Type               string `json:"type"`
	TemplateID         string `json:"environment_template_id,omitempty"`
	ContainerSize      string `json:"container_size,omitempty"`
	WorkspaceDirectory string `json:"workspace_directory,omitempty"`
	RemoteURL          string `json:"remote_url,omitempty"`
}

type sessionResource struct {
	ID              string              `json:"id"`
	Object          string              `json:"object"`
	Status          string              `json:"status"`
	Environment     environmentResource `json:"environment"`
	Agent           agentResource       `json:"agent"`
	Metadata        map[string]string   `json:"metadata"`
	RequiredActions []itemResource      `json:"required_actions"`
	Review          string              `json:"review"`
}

type itemResource struct {
	ID         string          `json:"id"`
	Type       string          `json:"type"`
	Name       string          `json:"name"`
	Role       string          `json:"role"`
	CallID     string          `json:"call_id"`
	TurnID     string          `json:"turn_id"`
	SubagentID string          `json:"subagent_id"`
	Status     string          `json:"status"`
	Arguments  json.RawMessage `json:"arguments"`
	Output     json.RawMessage `json:"output"`
	Error      string          `json:"error"`
	Content    []textBlock     `json:"content"`
}

type turnResource struct {
	ID         string `json:"id"`
	SessionID  string `json:"session_id"`
	SubagentID string `json:"subagent_id"`
	Status     string `json:"status"`
	StartedAt  int64  `json:"started_at"`
}

type page[T any] struct {
	Data    []T    `json:"data"`
	HasMore bool   `json:"has_more"`
	LastID  string `json:"last_id"`
}

type textBlock struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type message struct {
	Type    string      `json:"type"`
	Role    string      `json:"role"`
	Content []textBlock `json:"content"`
}

type inputEvent struct {
	Type    string    `json:"type"`
	Input   []message `json:"input,omitempty"`
	CallID  string    `json:"call_id,omitempty"`
	TurnID  string    `json:"turn_id,omitempty"`
	Output  *string   `json:"output,omitempty"`
	Success *bool     `json:"success,omitempty"`
	Error   string    `json:"error,omitempty"`
}

func (c *Client) getAgent(ctx context.Context, id string) (agentResource, error) {
	var agent agentResource
	if err := c.request(ctx, "read agent", http.MethodGet, "/v1/agents/"+id, nil, nil, "", &agent); err != nil {
		return agent, err
	}
	if agent.ID != id || agent.Object != "agent" || agent.Tools == nil {
		return agentResource{}, fmt.Errorf("%w: OpenAI saved agent readback", task.ErrUnknown)
	}
	return agent, nil
}

func (c *Client) verifyTemplate(ctx context.Context, id string) error {
	var template struct {
		ID     string `json:"id"`
		Object string `json:"object"`
	}
	path := "/v1/agents/environments/templates/" + id
	if err := c.request(ctx, "read environment template", http.MethodGet, path, nil, nil, "", &template); err != nil {
		return err
	}
	if template.ID != id || template.Object != "agent.environment.template" {
		return fmt.Errorf("%w: OpenAI environment template readback", task.ErrUnknown)
	}
	return nil
}

func listPages[T any](ctx context.Context, c *Client, path string, query url.Values) ([]T, error) {
	var records []T
	err := walkPages(ctx, c, path, query, func(data []T) (bool, error) {
		records = append(records, data...)
		return false, nil
	})
	if err != nil {
		return nil, err
	}
	return records, nil
}

// walkPages stops only on positive visitor evidence or complete pagination.
func walkPages[T any](ctx context.Context, c *Client, path string, query url.Values, visit func([]T) (bool, error)) error {
	query.Set("limit", "100")
	scan := task.HistoryScanForQuery(ctx, path, query.Encode())
	seen := make(map[string]bool)
	for {
		var p page[T]
		cursor := query.Get("after")
		cached, err := scan.Load(ctx, cursor, &p)
		if err != nil {
			return err
		}
		if !cached || !cacheablePage(p.Data) {
			// Refresh transitional items before any caller can infer absence.
			p = page[T]{}
			if err := c.request(ctx, "list session resources", http.MethodGet, path, query, nil, "", &p); err != nil {
				return err
			}
		}
		if p.Data == nil {
			return fmt.Errorf("%w: missing OpenAI page data", task.ErrUnknown)
		}
		stop, err := visit(p.Data)
		if err != nil {
			return err
		}
		if stop || !p.HasMore {
			return scan.Complete(ctx)
		}
		if !nativeID.MatchString(p.LastID) || seen[p.LastID] {
			break
		}
		if !cached && cacheablePage(p.Data) {
			if err := scan.Save(ctx, cursor, p); err != nil {
				return err
			}
		}
		seen[p.LastID] = true
		query.Set("after", p.LastID)
	}
	return fmt.Errorf("%w: OpenAI did not return complete session history", task.ErrUnknown)
}

func cacheablePage[T any](items []T) bool {
	for _, raw := range items {
		switch item := any(raw).(type) {
		case itemResource:
			switch item.Type {
			case functionOutput:
				if item.Status != "completed" && item.Status != "failed" {
					return false
				}
			default:
				if item.Status == "in_progress" || item.Status == "pending" {
					return false
				}
			}
		case turnResource:
			if item.Status != "completed" && item.Status != "failed" && item.Status != "cancelled" {
				return false
			}
		}
	}
	return true
}

func (c *Client) sendEvent(ctx context.Context, sessionID, key string, event inputEvent) error {
	payload := struct {
		Events []inputEvent `json:"events"`
	}{Events: []inputEvent{event}}
	return c.request(ctx, "submit session event", http.MethodPost, sessionsPath+"/"+sessionID+"/events", nil, payload, key, nil)
}
