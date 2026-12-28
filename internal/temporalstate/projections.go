package temporalstate

import (
	"reflect"
	"slices"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
)

func (s *State) validateArchivedExecutions(previous, next workflow.Record) error {
	for i, before := range previous.Members {
		after := next.Members[i]
		if before.ExecutionID == after.ExecutionID {
			continue
		}
		closed, exists := s.Executions[before.ExecutionID]
		if before.PortableRecovery() && (!exists || !matchesSelection(before.Workflow, closed.Workflow) ||
			workflow.ShutdownBlock(previous, before, closed) != "") {
			return task.ErrUnknown
		}
		if !exists && !before.Materialized && before.SessionID == "" && before.ClaimObservation == nil && before.CreateFailure == nil {
			continue
		}
		if !exists {
			return task.ErrNotFound
		}
		if closed.State != task.Closed || closed.ParentID != previous.ID || closed.WorkItemID != before.ID ||
			closed.Attempt != before.Attempt || closed.SessionID != before.SessionID || closed.ResourcesRetained != before.ResourcesRetained ||
			!reflect.DeepEqual(closed.ClaimObservation, before.ClaimObservation) || !slices.Equal(closed.ClaimPollHistory, before.ClaimPollHistory) ||
			!reflect.DeepEqual(closed.CreateFailure, before.CreateFailure) {
			return task.ErrConflict
		}
		if queueHeld(closed) {
			return task.ErrUnknown
		}
	}
	return nil
}

func (s *State) validateCreateFailureProjections(previous, next workflow.Record) error {
	for i, member := range next.Members {
		if member.CreateFailure == nil {
			continue
		}
		if i >= len(previous.Members) || !member.CreateFailure.Valid() || !member.Materialized {
			return task.ErrInvalid
		}
		if reflect.DeepEqual(previous.Members[i].CreateFailure, member.CreateFailure) {
			continue
		}
		child, exists := s.Executions[member.ExecutionID]
		if !exists || child.ParentID != next.ID || child.WorkItemID != member.ID || child.Attempt != member.Attempt ||
			!reflect.DeepEqual(child.CreateFailure, member.CreateFailure) {
			return task.ErrConflict
		}
	}
	return nil
}

func (s *State) validateRetentionProjections(previous, next workflow.Record) error {
	verify := func(memberID, executionID string, attempt int64, retained bool) error {
		child, exists := s.Executions[executionID]
		if !exists {
			return task.ErrNotFound
		}
		if !next.Workflow.InspectionRetention && child.PauseStage != task.PauseRetained {
			return task.ErrInvalid
		}
		if child.State != task.Closed || child.ParentID != next.ID || child.WorkItemID != memberID ||
			child.Attempt != attempt || child.ResourcesRetained != retained || (!retained && !child.PurgeRequested) {
			return task.ErrConflict
		}
		return nil
	}
	for i, member := range next.Members {
		if member.Workflow.InspectionRetention != next.Workflow.InspectionRetention {
			return task.ErrInvalid
		}
		if i >= len(previous.Members) {
			if member.ResourcesRetained || len(member.PriorExecutions) != 0 {
				return task.ErrInvalid
			}
			continue
		}
		before := previous.Members[i]
		if before.ExecutionID == member.ExecutionID && before.ResourcesRetained != member.ResourcesRetained {
			if member.State != task.Closed {
				return task.ErrInvalid
			}
			if err := verify(member.ID, member.ExecutionID, member.Attempt, member.ResourcesRetained); err != nil {
				return err
			}
		}
		for j, prior := range before.PriorExecutions {
			if prior.ResourcesRetained && !member.PriorExecutions[j].ResourcesRetained {
				if err := verify(member.ID, prior.ID, prior.Attempt, false); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (s *State) verifyCleanup() error {
	if !s.Durable.RetainsInspection() || !s.Graph.StopRequested && s.Graph.State != "closed" {
		return task.ErrConflict
	}
	verify := func(memberID, executionID string, attempt int64, required bool) error {
		child, exists := s.Executions[executionID]
		if !exists {
			if required {
				return task.ErrConflict
			}
			return nil
		}
		if child.ParentID != s.Graph.ID || child.WorkItemID != memberID || child.Attempt != attempt || child.State != task.Closed || child.ResourcesRetained || queueHeld(child) {
			return task.ErrConflict
		}
		return nil
	}
	for _, m := range s.Graph.Members {
		if m.State != task.Closed || m.ResourcesRetained {
			return task.ErrConflict
		}
		if err := verify(m.ID, m.ExecutionID, m.Attempt, m.Materialized || m.SessionID != "" || m.SandboxName != ""); err != nil {
			return err
		}
		for _, p := range m.PriorExecutions {
			if p.ResourcesRetained {
				return task.ErrConflict
			}
			if err := verify(m.ID, p.ID, p.Attempt, p.SessionID != "" || p.SandboxName != "" || p.ClaimObservation != nil || p.CreateFailure != nil); err != nil {
				return err
			}
		}
	}
	return nil
}
