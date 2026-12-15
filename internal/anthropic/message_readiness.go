package anthropic

import (
	"context"
	"fmt"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

// messageReadiness leaves synchronous tool work uninterrupted. An idle session
// waiting for a tool result can reject a stand-alone user.message.
func (c *Client) messageReadiness(ctx context.Context, req task.CreateRequest, session sessionResource) error {
	events, err := c.listEvents(ctx, req, session.ID, "agent.tool_use", "user.tool_result", "agent.tool_result",
		"agent.custom_tool_use", "user.custom_tool_result", "session.status_idle", "session.status_running")
	if err != nil {
		return err
	}
	native, custom := make(map[string]bool), make(map[string]bool)
	blocked := make(map[string]bool)
	unknownBlocker := false
	for _, event := range events {
		if event.SessionThreadID != "" {
			continue
		}
		switch event.Type {
		case "agent.tool_use":
			if nativeWorkerTool(event.Name) && nativeID.MatchString(event.ID) {
				native[event.ID] = true
			}
		case "agent.custom_tool_use":
			if nativeID.MatchString(event.ID) {
				custom[event.ID] = true
			}
		case "user.tool_result", "agent.tool_result":
			if nativeID.MatchString(event.ID) {
				delete(native, event.ToolUseID)
				delete(blocked, event.ToolUseID)
			}
		case "user.custom_tool_result":
			if nativeID.MatchString(event.ID) {
				delete(custom, event.CustomToolUseID)
				delete(blocked, event.CustomToolUseID)
			}
		case "session.status_running":
			clear(blocked)
			unknownBlocker = false
		case "session.status_idle":
			switch event.StopReason.Type {
			case "requires_action":
				clear(blocked)
				unknownBlocker = len(event.StopReason.EventIDs) == 0
				for _, id := range event.StopReason.EventIDs {
					if !nativeID.MatchString(id) {
						unknownBlocker = true
						continue
					}
					blocked[id] = true
				}
			case "":
				// An older or incomplete status does not settle a tool.
			default:
				clear(native)
				clear(custom)
				clear(blocked)
				unknownBlocker = false
			}
		}
	}
	if len(native) != 0 || len(custom) != 0 || session.Status == "idle" && (len(blocked) != 0 || unknownBlocker) {
		return fmt.Errorf("%w: Anthropic session is waiting on a root tool", task.ErrUnavailable)
	}
	return nil
}
