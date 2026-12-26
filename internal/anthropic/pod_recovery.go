package anthropic

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

const interruptedToolText = "The worker Pod terminated before this tool call's result was confirmed. Its side effects may already have occurred. The persistent workspace is preserved. Inspect the files and verify any external effects before deciding whether to retry. This is not a successful command result."

func nativeWorkerTool(name string) bool {
	return slices.Contains([]string{"bash", "read", "write", "edit", "glob", "grep"}, name)
}

func (c *Client) podRecoveryEvents(ctx context.Context, req task.CreateRequest, id string, claim task.Claim) ([]eventResource, error) {
	if !task.IsSelfHosted(req.Workflow.Binding) || claim.SessionID != id || claim.ID == "" {
		return nil, task.ErrInvalid
	}
	if _, err := c.getSession(ctx, req, id); err != nil {
		return nil, err
	}
	if _, err := c.getWork(ctx, req.Workflow.Binding.EnvironmentID, claim); err != nil {
		return nil, err
	}
	return c.listEvents(ctx, req, id, "agent.tool_use", "user.tool_result", "agent.tool_result")
}

// PreparePodRecovery excludes managed workflow tools, which have their own durable
// reply authority, and provider-hosted tools not executed by the dead worker.
func (c *Client) PreparePodRecovery(ctx context.Context, req task.CreateRequest, id string, claim task.Claim) (task.PodRecoverySnapshot, error) {
	events, err := c.podRecoveryEvents(ctx, req, id, claim)
	if err != nil {
		return task.PodRecoverySnapshot{}, err
	}
	settled := make(map[string]bool)
	for _, ev := range events {
		if ev.Type == "user.tool_result" || ev.Type == "agent.tool_result" {
			if !nativeID.MatchString(ev.ID) || !nativeID.MatchString(ev.ToolUseID) {
				return task.PodRecoverySnapshot{}, task.ErrUnknown
			}
			settled[ev.ToolUseID] = true
		}
	}
	var result []task.InterruptedTool
	seen := make(map[string]task.InterruptedTool)
	for _, ev := range events {
		if ev.Type != "agent.tool_use" || !nativeWorkerTool(ev.Name) || settled[ev.ID] {
			continue
		}
		if !nativeID.MatchString(ev.ID) || (ev.SessionThreadID != "" && !nativeID.MatchString(ev.SessionThreadID)) {
			return task.PodRecoverySnapshot{}, task.ErrUnknown
		}
		if ev.EvaluatedPermission != "allow" {
			return task.PodRecoverySnapshot{}, fmt.Errorf("%w: native call permission unconfirmed", task.ErrUnknown)
		}
		call := task.InterruptedTool{ID: ev.ID, Name: ev.Name, ThreadID: ev.SessionThreadID}
		if prior, ok := seen[call.ID]; ok {
			if prior != call {
				return task.PodRecoverySnapshot{}, task.ErrUnknown
			}
			continue
		}
		seen[call.ID] = call
		result = append(result, call)
	}
	work, err := c.getWork(ctx, req.Workflow.Binding.EnvironmentID, claim)
	if err != nil {
		return task.PodRecoverySnapshot{}, err
	}
	if work.State != "active" && work.State != "starting" {
		return task.PodRecoverySnapshot{}, task.ErrConflict
	}
	if work.LatestHeartbeat != "" && !timestampPresent(work.LatestHeartbeat) {
		return task.PodRecoverySnapshot{}, task.ErrUnknown
	}
	return task.PodRecoverySnapshot{Tools: result, LastHeartbeat: work.LatestHeartbeat}, nil
}

// InterruptedToolSettled accepts existing native results without overwriting
// successful work whose result arrived after the Pod failed.
func (c *Client) InterruptedToolSettled(ctx context.Context, req task.CreateRequest, id string, claim task.Claim, call task.InterruptedTool) (bool, error) {
	events, err := c.podRecoveryEvents(ctx, req, id, claim)
	if err != nil {
		return false, err
	}
	found, settled := false, false
	for _, ev := range events {
		if ev.Type == "agent.tool_use" && ev.ID == call.ID {
			if ev.Name != call.Name || ev.SessionThreadID != call.ThreadID || ev.EvaluatedPermission != "allow" || !nativeWorkerTool(ev.Name) {
				return false, task.ErrConflict
			}
			found = true
		}
		if (ev.Type == "user.tool_result" || ev.Type == "agent.tool_result") && ev.ToolUseID == call.ID {
			if !nativeID.MatchString(ev.ID) {
				return false, task.ErrUnknown
			}
			settled = true
		}
	}
	if !found {
		return false, task.ErrUnknown
	}
	return settled, nil
}

// ReportInterruptedTool never re-executes the original command. The engine saves
// intent first and confirms acceptance from native history before replacing Pod.
func (c *Client) ReportInterruptedTool(ctx context.Context, req task.CreateRequest, id string, claim task.Claim, call task.InterruptedTool) error {
	if !nativeID.MatchString(call.ID) || !nativeWorkerTool(call.Name) || claim.SessionID != id {
		return task.MutationNotDispatched(task.ErrInvalid)
	}
	settled, err := c.InterruptedToolSettled(ctx, req, id, claim, call)
	if err != nil {
		return task.MutationNotDispatched(err)
	}
	if settled {
		return nil
	}
	// Built-in results require the per-work session credential, not the
	// application API key used to verify ownership above.
	token, err := recoverySessionToken(claim.Secret)
	if err != nil {
		return task.MutationNotDispatched(err)
	}
	scoped := *c
	scoped.apiKey = token
	scoped.workspaceID = ""
	isError := true
	_, err = scoped.sendEvent(ctx, id, eventRequest{Type: "user.tool_result", ToolUseID: call.ID, Content: []textBlock{{Type: "text", Text: interruptedToolText}}, IsError: &isError})
	return err
}

var _ task.InterruptedToolRuntime = (*Client)(nil)

// Match the official worker's work-secret encoding, but fail closed rather than
// falling back to a broader credential. Never include secret bytes in errors.
func recoverySessionToken(secret string) (string, error) {
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(secret, "="))
	if err != nil {
		return "", task.ErrInvalid
	}
	defer clear(raw)
	var payload struct {
		SessionsToken string `json:"sessions_token"`
	}
	if json.Unmarshal(raw, &payload) != nil || !validCredential(payload.SessionsToken) {
		return "", task.ErrInvalid
	}
	return payload.SessionsToken, nil
}
