package anthropic

import (
	"context"
	"fmt"
	"net/http"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

var _ task.InspectionRuntime = (*Client)(nil)

// Quiesce interrupts the current turn and stops exact claimed work gracefully.
func (c *Client) Quiesce(ctx context.Context, req task.CreateRequest, id string, claim task.Claim) error {
	if !req.Workflow.InspectionRetention {
		return task.ErrInvalid
	}
	session, err := c.getSession(ctx, req, id)
	if err != nil {
		return err
	}
	work, err := c.inspectionWork(ctx, req, id, claim)
	if err != nil {
		return err
	}
	switch session.Status {
	case "running", "rescheduling":
		return c.interrupt(ctx, req, id)
	case "idle", "terminated":
	default:
		return fmt.Errorf("%w: unrecognized Anthropic inspection session status", task.ErrUnknown)
	}
	if task.IsSelfHosted(req.Workflow.Binding) && work.State != "stopped" {
		if work.State == "queued" || work.State == "starting" || work.State == "active" {
			body := struct {
				Force bool `json:"force"`
			}{Force: false}
			if err := c.request(ctx, "gracefully stop work for inspection", http.MethodPost, workPath(work.EnvironmentID)+"/"+work.ID+"/stop", nil, body, nil, work.EnvironmentID); err != nil {
				return err
			}
		}
		return fmt.Errorf("%w: waiting for Anthropic worker shutdown", task.ErrUnavailable)
	}
	closedRuns, err := c.noOpenInspectionRuns(ctx, req, id)
	if err != nil {
		return err
	}
	if !closedRuns {
		return fmt.Errorf("%w: Anthropic session has open workflow runs", task.ErrUnknown)
	}
	return nil
}

// VerifyQuiesced reads exact retained session and work evidence without mutation.
func (c *Client) VerifyQuiesced(ctx context.Context, req task.CreateRequest, id string, claim task.Claim) (bool, error) {
	session, err := c.getSession(ctx, req, id)
	if err != nil {
		return false, err
	}
	if session.Status != "idle" && session.Status != "terminated" {
		return false, nil
	}
	work, err := c.inspectionWork(ctx, req, id, claim)
	if err != nil {
		return false, err
	}
	if task.IsSelfHosted(req.Workflow.Binding) && work.State != "stopped" {
		return false, nil
	}
	return c.noOpenInspectionRuns(ctx, req, id)
}

func (c *Client) inspectionWork(ctx context.Context, req task.CreateRequest, id string, claim task.Claim) (workResource, error) {
	if !task.IsSelfHosted(req.Workflow.Binding) {
		return workResource{}, nil
	}
	if claim.SessionID != id || claim.ID == "" {
		return workResource{}, fmt.Errorf("%w: missing exact Anthropic work identity for retained session", task.ErrUnknown)
	}
	work, err := c.getWork(ctx, req.Workflow.Binding.EnvironmentID, claim)
	if err != nil {
		return workResource{}, err
	}
	switch work.State {
	case "queued", "starting", "active", "stopping", "stopped":
		return work, nil
	default:
		return workResource{}, fmt.Errorf("%w: unrecognized Anthropic inspection work status", task.ErrUnknown)
	}
}

func (c *Client) noOpenInspectionRuns(ctx context.Context, req task.CreateRequest, sessionID string) (bool, error) {
	events, err := c.listEvents(ctx, req, sessionID, "workflow_run.created", "workflow_run.status_ended")
	if err != nil {
		return false, err
	}
	open := make(map[string]bool)
	for _, event := range events {
		if !nativeID.MatchString(event.WorkflowRunID) {
			return false, fmt.Errorf("%w: malformed Anthropic workflow run identity", task.ErrUnknown)
		}
		switch event.Type {
		case "workflow_run.created":
			open[event.WorkflowRunID] = true
		case "workflow_run.status_ended":
			delete(open, event.WorkflowRunID)
		}
	}
	return len(open) == 0, nil
}
