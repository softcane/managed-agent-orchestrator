package anthropic

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

type eventResource struct {
	Type                string          `json:"type"`
	ID                  string          `json:"id"`
	Name                string          `json:"name"`
	Input               json.RawMessage `json:"input"`
	ToolUseID           string          `json:"tool_use_id"`
	EvaluatedPermission string          `json:"evaluated_permission"`
	CustomToolUseID     string          `json:"custom_tool_use_id"`
	IsError             bool            `json:"is_error"`
	Content             json.RawMessage `json:"content"`
	SessionThreadID     string          `json:"session_thread_id"`
	WorkflowRunID       string          `json:"workflow_run_id"`
	StopReason          struct {
		Type     string   `json:"type"`
		EventIDs []string `json:"event_ids"`
	} `json:"stop_reason"`
}

func (c *Client) listEvents(ctx context.Context, req task.CreateRequest, sessionID string, types ...string) ([]eventResource, error) {
	if !nativeID.MatchString(sessionID) {
		return nil, fmt.Errorf("%w: invalid anthropic session identity", task.ErrInvalid)
	}
	path := sessionsPath + "/" + sessionID + "/events"
	query := url.Values{"order": {"asc"}, "limit": {"100"}, "types[]": types}
	var events []eventResource
	ctx = c.historyContext(ctx, req, "events", sessionID)
	scan := task.HistoryScanForQuery(ctx, path, query.Encode()).KeepPrefix()
	seen := make(map[string]bool)
	for {
		var result page[eventResource]
		cursor := query.Get("page")
		cached, err := scan.Load(ctx, cursor, &result)
		if err != nil {
			return nil, err
		}
		if !cached {
			if err := c.request(ctx, "list events", http.MethodGet, path, query, nil, &result, ""); err != nil {
				return nil, err
			}
		}
		if result.Data == nil {
			return nil, fmt.Errorf("%w: missing anthropic event page data", task.ErrUnknown)
		}
		for _, event := range result.Data {
			for _, eventType := range types {
				if event.Type == eventType {
					events = append(events, event)
					break
				}
			}
		}
		if result.NextPage == "" {
			return events, scan.Complete(ctx)
		}
		if len(result.NextPage) > 4096 || seen[result.NextPage] {
			break
		}
		if !cached {
			if err := scan.Save(ctx, cursor, result); err != nil {
				return nil, err
			}
		}
		seen[result.NextPage] = true
		query.Set("page", result.NextPage)
	}
	return nil, fmt.Errorf("%w: anthropic event read did not reach the end of history", task.ErrUnknown)
}

// Observe reads worker connection evidence and the first workflow result.
func (c *Client) Observe(ctx context.Context, req task.CreateRequest, sessionID string, claim task.Claim) (task.Observation, error) {
	session, err := c.getSession(ctx, req, sessionID)
	if err != nil {
		return task.Observation{}, err
	}
	observation := task.Observation{Failed: session.Status == "terminated"}
	if task.UsesSandbox(req.Workflow.Binding) {
		if claim.SessionID != sessionID {
			return task.Observation{}, fmt.Errorf("%w: anthropic work and session identities differ", task.ErrInvalid)
		}
		work, workErr := c.getWork(ctx, req.Workflow.Binding.EnvironmentID, claim)
		if workErr != nil && !errors.Is(workErr, task.ErrNotFound) {
			return task.Observation{}, workErr
		}
		observation.Connected = timestampPresent(work.LatestHeartbeat) &&
			(work.State == "active" || work.State == "stopping" || work.State == "stopped")
		observation.Failed = observation.Failed || errors.Is(workErr, task.ErrNotFound) || work.State == "stopped"
	} else {
		switch session.Status {
		case "running", "rescheduling", "idle":
			observation.Connected = true
		case "terminated":
		default:
			return task.Observation{}, fmt.Errorf("%w: unrecognized anthropic session status", task.ErrUnknown)
		}
	}
	eventTypes := []string{"session.status_terminated", "session.status_idle"}

	events, err := c.listEvents(ctx, req, sessionID, eventTypes...)
	if err != nil {
		return task.Observation{}, err
	}
	lastIdleReason := ""
	for _, event := range events {
		switch event.Type {
		case "session.status_terminated":
			observation.Failed = true
		case "session.status_idle":
			lastIdleReason = event.StopReason.Type
		}
	}
	if session.Status == "idle" && lastIdleReason == "budget_reached" {
		observation.Failed = true
	}
	return observation, nil
}

func (c *Client) sendEvent(ctx context.Context, sessionID string, event eventRequest) (eventResource, error) {
	if !nativeID.MatchString(sessionID) {
		return eventResource{}, fmt.Errorf("%w: invalid anthropic session identity", task.ErrInvalid)
	}
	body := struct {
		Events []eventRequest `json:"events"`
	}{Events: []eventRequest{event}}
	var response page[eventResource]
	path := sessionsPath + "/" + sessionID + "/events"
	if err := c.request(ctx, "send event", http.MethodPost, path, nil, body, &response, ""); err != nil {
		return eventResource{}, err
	}
	if len(response.Data) != 1 || response.Data[0].Type != event.Type || !nativeID.MatchString(response.Data[0].ID) {
		return eventResource{}, fmt.Errorf("%w: anthropic event response did not verify acceptance", task.ErrUnknown)
	}
	return response.Data[0], nil
}

var _ task.TeamRuntime = (*Client)(nil)
var _ task.QueueRuntime = (*Client)(nil)
var _ task.CapabilityProvider = (*Client)(nil)
