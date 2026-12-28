package temporalstate

import (
	"errors"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

func TestPauseExecutionFencesStaleIntentAndPersistsRetentionAtomically(t *testing.T) {
	t.Parallel()
	now := time.Now()
	s, child := executionClaimFixture(now)
	child.Claim = task.Claim{}
	child.ClaimObservation = nil
	child.ClaimAttempted = false
	child.State = task.Running
	child.Workflow.Binding.Mode = task.OrchestratorManaged
	s.Executions[child.ID] = child
	s.Graph.Repositories = map[string]task.RepositorySnapshot{"repo": {}}
	s.Durable.Deadline = now.Add(time.Hour)
	s.Durable.DesiredState = durable.Paused
	s.Durable.Revision = 8

	child.PauseRevision = 7
	child.PauseStage = task.PauseStopping
	child.StopRequested = true
	child.State = task.Stopping
	if _, err := s.apply(claimUpdate(child), now); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("stale pause revision accepted: %v", err)
	}
	child.PauseRevision = s.Durable.Revision
	if _, err := s.apply(claimUpdate(child), now); err != nil {
		t.Fatal(err)
	}
	child = s.Executions[child.ID]
	child.PauseStage = task.PauseDeleting
	if _, err := s.apply(claimUpdate(child), now); !errors.Is(err, task.ErrInvalid) {
		t.Fatalf("stage omitted native shutdown evidence: %v", err)
	}
	child.PauseStage = task.PauseVerifying
	if _, err := s.apply(claimUpdate(child), now); err != nil {
		t.Fatal(err)
	}
	child = s.Executions[child.ID]
	child.PauseStage = task.PauseRetained
	child.State = task.Closed
	child.ResourcesRetained = true
	child.Reason = task.PauseWorkspaceRetainedReason
	if _, err := s.apply(claimUpdate(child), now); err != nil {
		t.Fatal(err)
	}
	if !s.Durable.WorkspaceRetention || s.Durable.Revision != 9 || !s.Executions[child.ID].ResourcesRetained {
		t.Fatal("late-edit retention did not atomically update execution and command authority")
	}
	child = s.Executions[child.ID]
	child.PurgeRequested = true
	if _, err := s.apply(claimUpdate(child), now); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("purge accepted without a destructive command: %v", err)
	}
	s.Durable.DesiredState = durable.Cancelled
	if _, err := s.apply(claimUpdate(child), now); err != nil {
		t.Fatalf("cancellation could not purge retained sandbox: %v", err)
	}
}

func TestRetainedPauseKeepsPrivateOwnershipEvidenceUntilDeletion(t *testing.T) {
	now := time.Now()
	s, r := executionClaimFixture(now)
	response, err := s.apply(claimUpdate(r), now)
	if err != nil {
		t.Fatal(err)
	}
	r = response.privateExecution()
	s.Graph.Repositories = map[string]task.RepositorySnapshot{"repo": {}}
	s.Durable.Deadline = now.Add(time.Hour)
	s.Durable.DesiredState = durable.Paused
	s.Durable.Revision = 8
	r.PauseRevision = 8
	r.StopRequested = true
	r.State = task.Stopping
	for _, stage := range []task.PauseStage{task.PauseStopping, task.PauseVerifying} {
		r.PauseStage = stage
		response, err = s.apply(claimUpdate(r), now)
		if err != nil {
			t.Fatal(err)
		}
		r = response.privateExecution()
	}
	r.PauseStage = task.PauseRetained
	r.State = task.Closed
	r.ResourcesRetained = true
	r.Reason = task.PauseWorkspaceRetainedReason
	r.Claim.Secret = ""
	if _, err := s.apply(claimUpdate(r), now); !errors.Is(err, task.ErrInvalid) {
		t.Fatalf("retention discarded evidence required for Kubernetes cleanup: %v", err)
	}
	r.Claim.Secret = claimSecretFixture
	response, err = s.apply(claimUpdate(r), now)
	if err != nil {
		t.Fatal(err)
	}
	r = response.privateExecution()
	if r.Claim.Secret != claimSecretFixture || s.Executions[r.ID].Claim.Secret != "" {
		t.Fatal("ownership evidence must survive only in private transport")
	}
	s.Durable.DesiredState = durable.Cancelled
	r.PurgeRequested = true
	response, err = s.apply(claimUpdate(r), now)
	if err != nil {
		t.Fatal(err)
	}
	r = response.privateExecution()
	r.ResourcesRetained = false
	r.Claim.Secret = ""
	response, err = s.apply(claimUpdate(r), now)
	if err != nil {
		t.Fatal(err)
	}
	if response.privateExecution().Claim.Secret != "" || s.ExecutionClaimSecrets[r.ID] != "" {
		t.Fatal("confirmed resource deletion did not clear private evidence")
	}
}
