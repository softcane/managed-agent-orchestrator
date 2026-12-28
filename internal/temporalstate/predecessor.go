package temporalstate

import (
	"context"
	"reflect"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

var _ task.RetiredClaimOwner = (*Client)(nil)
var _ task.RetainedClaimOwner = (*Client)(nil)

// RetiredClaimOwner verifies a closed predecessor within the same task and provider binding.
func (s *Client) RetiredClaimOwner(ctx context.Context, r task.Record, o task.PollObservation) (bool, error) {
	_, found, err := s.predecessor(ctx, r, o, "closed_predecessor")
	return found, err
}

// RetainedClaimOwner returns a retained predecessor for a fresh native quiescence check.
func (s *Client) RetainedClaimOwner(ctx context.Context, r task.Record, o task.PollObservation) (task.Record, bool, error) {
	return s.predecessor(ctx, r, o, "retained_predecessor")
}
func (s *Client) predecessor(ctx context.Context, r task.Record, o task.PollObservation, disposition string) (task.Record, bool, error) {
	response, err := s.query(ctx, r.Namespace, r.ParentID, Request{Kind: "state"})
	if err != nil {
		return task.Record{}, false, err
	}
	if response.State == nil {
		return task.Record{}, false, task.ErrUnavailable
	}
	current, ok := response.State.Executions[r.ID]
	if !ok || current.ParentID != r.ParentID || current.WorkItemID != r.WorkItemID || current.Attempt != r.Attempt || !reflect.DeepEqual(current.ClaimObservation, &o) {
		return task.Record{}, false, nil
	}
	return response.State.predecessorClaim(current, o, disposition)
}
func (s *State) predecessorClaim(record task.Record, observation task.PollObservation, disposition string) (task.Record, bool, error) {
	classified := observation
	// The receipt had to describe an exact stopped item before the separate
	// ownership and native quiescence checks can classify it.
	classified.Disposition = "closed_predecessor"
	retained := disposition == "retained_predecessor"
	if observation.Disposition != "" || !classified.ConfirmsRetiredWork() || record.StopRequested ||
		record.State == task.Closed || retained && !record.Workflow.InspectionRetention || !record.ClaimAttempted || record.Claim != (task.Claim{}) ||
		record.ExecutionBackend != "temporal" || record.ParentID == "" || record.WorkItemID == "" ||
		observation.SessionID == record.SessionID || observation.EnvironmentID != record.Workflow.Binding.EnvironmentID ||
		record.Workflow.Binding.Provider != "anthropic" || !task.UsesSandbox(record.Workflow.Binding) {
		return task.Record{}, false, nil
	}
	graph := s.Graph
	currentMember := false
	for _, member := range graph.Members {
		if member.ID == record.WorkItemID {
			currentMember = member.ExecutionID == record.ID && member.Attempt == record.Attempt && matchesSelection(member.Workflow, record.Workflow)
			break
		}
	}
	if !currentMember {
		return task.Record{}, false, nil
	}

	// A new sibling assignment may encounter the terminal work of an earlier
	// sibling. Each execution has its own frozen recipe. An identical provider
	// binding establishes the scope both executions use to access the queue.
	type candidate struct {
		memberID, executionID string
		attempt               int64
		recipe                task.Workflow
	}
	var candidates []candidate
	for _, member := range graph.Members {
		if member.SessionID == observation.SessionID {
			candidates = append(candidates, candidate{memberID: member.ID, executionID: member.ExecutionID, attempt: member.Attempt, recipe: member.Workflow})
		}
		for _, prior := range member.PriorExecutions {
			if prior.SessionID == observation.SessionID {
				recipe := member.Workflow
				if member.Checkpoint != nil && prior.Checkpoint == nil {
					// Cross-provider replacement changed the active binding. Reconstruct
					// the original one from the immutable admission snapshot.
					recipe.Binding = graph.Workflow.Binding
					if member.Role != "coordinator" {
						recipe.Binding = graph.FrozenBindings[member.Role]
					}
				}
				candidates = append(candidates, candidate{memberID: member.ID, executionID: prior.ID, attempt: prior.Attempt, recipe: recipe})
			}
		}
	}
	if len(candidates) != 1 || !reflect.DeepEqual(candidates[0].recipe.Binding.ForRuntime(record.Workflow.Binding.EnvironmentID), record.Workflow.Binding) {
		return task.Record{}, false, nil
	}
	owner := candidates[0]
	old, ok := s.Executions[owner.executionID]
	if !ok {
		return task.Record{}, false, nil
	}
	// A paused sandbox can retain files after its native writer is closed.
	nativeRetained := old.ResourcesRetained && old.PauseStage != task.PauseRetained
	if old.State != task.Closed || old.ExecutionBackend != "temporal" || old.ParentID != record.ParentID ||
		old.WorkItemID != owner.memberID || old.Attempt != owner.attempt || old.ID == record.ID ||
		old.SessionID != observation.SessionID || old.Claim.ID != observation.WorkID ||
		old.Claim.SessionID != observation.SessionID || !matchesSelection(owner.recipe, old.Workflow) || !reflect.DeepEqual(old.Workflow.Binding, record.Workflow.Binding) ||
		nativeRetained != retained || retained && (!old.Workflow.InspectionRetention || old.PurgeRequested) {
		return task.Record{}, false, nil
	}
	if !task.ReceivedOwnedClaim(old) && (disposition != "closed_predecessor" || !cleanupRetirementEligible(old)) {
		return task.Record{}, false, nil
	}
	return old, true, nil
}

func matchesSelection(recipe, execution task.Workflow) bool {
	recipe.Binding = recipe.Binding.ForRuntime(execution.Binding.EnvironmentID)
	return sameWorkflow(recipe, execution)
}
