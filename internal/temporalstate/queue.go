package temporalstate

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"
)

// QueueState is a durable reservation of a provider-native environment. It has no
// expiry: an ambiguous claim stays quarantined across task closure and restarts.
type QueueState struct {
	Rejected    map[string]int64           `json:"rejected,omitempty"`
	Retired     map[string]bool            `json:"retired"`
	RetiredWork map[string]QueueRetirement `json:"retired_work,omitempty"`
	Owner       string                     `json:"owner"`
	Changes     int                        `json:"changes"`
}

// QueueCommand acquires or permanently retires one execution's native queue reservation.
type QueueCommand struct {
	Owner      string           `json:"owner"`
	Release    bool             `json:"release"`
	Retirement *QueueRetirement `json:"retirement,omitempty"`
}

// QueueWorkflow serializes native queue ownership and carries quarantine across rollover.
func QueueWorkflow(ctx workflow.Context, state QueueState) error {
	if state.Retired == nil {
		state.Retired = make(map[string]bool)
	}
	if err := workflow.SetUpdateHandler(ctx, poolUpdate, func(_ workflow.Context, req PoolRequest) (bool, error) {
		return state.tryPool(req), nil
	}); err != nil {
		return err
	}
	if err := workflow.SetUpdateHandler(ctx, "reserve", func(_ workflow.Context, cmd QueueCommand) (bool, error) {
		state.Changes++
		if cmd.Owner == "" {
			return false, nil
		}
		if cmd.Release {
			state.Retired[cmd.Owner] = true
			delete(state.Rejected, cmd.Owner)
			if state.Owner == cmd.Owner {
				if r := cmd.Retirement; r != nil && r.valid() && r.owner() == cmd.Owner {
					if state.RetiredWork == nil {
						state.RetiredWork = make(map[string]QueueRetirement)
					}
					key := r.key()
					if previous, found := state.RetiredWork[key]; !found {
						state.RetiredWork[key] = *r
					} else if previous != *r {
						// Contradictory provenance stays unusable across rollover.
						state.RetiredWork[key] = QueueRetirement{}
					}
				}
				state.Owner = ""
			}
			return true, nil
		}
		if state.Retired[cmd.Owner] {
			return false, nil
		}
		if state.Owner != "" && state.Owner != cmd.Owner {
			return false, nil
		}
		if state.Owner == "" {
			state.Owner = cmd.Owner
		}
		return true, nil
	}); err != nil {
		return err
	}
	if err := workflow.SetQueryHandler(ctx, "owner", func() (string, error) { return state.Owner, nil }); err != nil {
		return err
	}
	if err := workflow.SetQueryHandler(ctx, retirementQuery, func(request QueueRetirement) (bool, error) {
		receipt := state.RetiredWork[request.key()]
		return request.valid() && state.Owner == request.owner() && receipt.valid() &&
			state.Retired[receipt.owner()] && receipt.ParentID != request.ParentID &&
			receipt.ExecutionID != request.ExecutionID && receipt.Namespace == request.Namespace &&
			receipt.AuthorityDigest == request.AuthorityDigest && receipt.WorkID == request.WorkID &&
			receipt.SessionID == request.SessionID, nil
	}); err != nil {
		return err
	}
	if err := workflow.Await(ctx, func() bool { return state.Changes >= 200 || workflow.GetInfo(ctx).GetContinueAsNewSuggested() }); err != nil {
		return err
	}
	if err := workflow.Await(ctx, func() bool { return workflow.AllHandlersFinished(ctx) }); err != nil {
		return err
	}
	state.Changes = 0
	return workflow.NewContinueAsNewError(ctx, QueueWorkflowName, state)
}
func queueID(record task.Record) string {
	sum := sha256.Sum256([]byte(record.Workflow.Binding.Provider + "\x00" + record.Workflow.Binding.EnvironmentID))
	return "mao-queue-" + hex.EncodeToString(sum[:])
}
func (s *Client) reserveQueue(ctx context.Context, r task.Record) error {
	return s.queue(ctx, r, false)
}
func (s *Client) releaseQueue(ctx context.Context, r task.Record) error {
	if r.Workflow.Binding.Provider != "anthropic" || !task.IsSelfHosted(r.Workflow.Binding) {
		return nil
	}
	return s.queue(ctx, r, true)
}
func (s *Client) queue(ctx context.Context, r task.Record, release bool) error {
	id := queueID(r)
	if err := s.startQueue(ctx, id); err != nil {
		return err
	}
	command := QueueCommand{Owner: r.Namespace + "/" + r.ID, Release: release}
	if release {
		command.Retirement = queueRetirement(r)
	}
	for {
		h, err := s.client.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{WorkflowID: id, UpdateName: "reserve", WaitForStage: client.WorkflowUpdateStageCompleted, Args: []any{command}})
		if err != nil {
			return classify(err)
		}
		var acquired bool
		if err = h.Get(ctx, &acquired); err != nil {
			return classify(err)
		}
		if acquired {
			return nil
		}
		select {
		case <-ctx.Done():
			return task.ErrUnavailable
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (s *Client) startQueue(ctx context.Context, id string) error {
	_, err := s.client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: s.config.TaskQueue, WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE, WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING}, QueueWorkflowName, QueueState{})
	if err != nil {
		return classify(err)
	}
	return nil
}
