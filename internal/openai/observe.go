package openai

import (
	"context"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

// Observe reports native execution independently of Sandbox readiness.
func (c *Client) Observe(ctx context.Context, req task.CreateRequest, sessionID string, _ task.Claim) (task.Observation, error) {
	session, err := c.getSession(ctx, req, sessionID)
	if err != nil {
		return task.Observation{}, err
	}
	observation := task.Observation{Connected: req.Workflow.Binding.Mode == task.ProviderHosted, Failed: session.Status == "failed"}
	if task.NeedsExecutor(req.Workflow.Binding) {
		started, err := c.hasStartedTurn(c.historyContext(ctx, req, "observe", sessionID), sessionID)
		if err != nil {
			return task.Observation{}, err
		}
		observation.Connected = started
	}

	return observation, nil
}

var _ task.TeamRuntime = (*Client)(nil)
var _ task.CapabilityProvider = (*Client)(nil)
