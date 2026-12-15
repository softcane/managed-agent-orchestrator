package openai

import (
	"context"
	"fmt"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

var _ task.InspectionRuntime = (*Client)(nil)

// Quiesce cancels the active root turn and keeps the owned session readable.
func (c *Client) Quiesce(ctx context.Context, req task.CreateRequest, id string, _ task.Claim) error {
	if !req.Workflow.InspectionRetention {
		return task.ErrInvalid
	}
	session, err := c.getSession(ctx, req, id)
	if err != nil {
		return err
	}
	if session.Status == "in_progress" || session.Status == "requires_action" {
		cancelled, err := c.cancelTurn(c.historyContext(ctx, req, "inspection-cancel", id), id)
		if err != nil {
			return err
		}
		if !cancelled && session.waitingForExecutor() {
			return fmt.Errorf("%w: OpenAI session awaits an executor without a cancellable turn", task.ErrUnknown)
		}
		return fmt.Errorf("%w: waiting for OpenAI turn cancellation", task.ErrUnavailable)
	}
	verified, err := c.verifyQuiescedSession(ctx, req, session)
	if err != nil {
		return err
	}
	if !verified {
		return fmt.Errorf("%w: waiting for OpenAI session quiescence", task.ErrUnavailable)
	}
	return nil
}

// VerifyQuiesced reads current session ownership, status and root turns.
func (c *Client) VerifyQuiesced(ctx context.Context, req task.CreateRequest, id string, _ task.Claim) (bool, error) {
	session, err := c.getSession(ctx, req, id)
	if err != nil {
		return false, err
	}
	return c.verifyQuiescedSession(ctx, req, session)
}

func (c *Client) verifyQuiescedSession(ctx context.Context, req task.CreateRequest, session sessionResource) (bool, error) {
	switch session.Status {
	case "idle", "failed":
	case "in_progress", "requires_action":
		return false, nil
	default:
		return false, fmt.Errorf("%w: unrecognized OpenAI inspection session status", task.ErrUnknown)
	}
	if len(session.RequiredActions) != 0 {
		return false, nil
	}
	turns, err := c.listTurns(c.historyContext(ctx, req, "inspection-verify", session.ID), session.ID)
	if err != nil {
		return false, err
	}
	for _, turn := range turns {
		switch turn.Status {
		case "completed", "failed", "cancelled":
		case "queued", "waiting", "in_progress":
			return false, nil
		default:
			return false, fmt.Errorf("%w: unrecognized OpenAI inspection turn status", task.ErrUnknown)
		}
	}
	return true, nil
}
