package temporalstate

import (
	"errors"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

func TestExecutionUpdatePreservesPodRecoveryEvidence(t *testing.T) {
	tests := []struct {
		name   string
		change func(*task.Record)
	}{
		{"erase restart budget", func(r *task.Record) { r.PodRestarts = nil }},
		{"rewrite restart identity", func(r *task.Record) { r.PodRestarts[0].UID = "foreign" }},
		{"erase current pod", func(r *task.Record) { r.WorkspacePod = nil }},
		{"replace without recovery", func(r *task.Record) { r.WorkspacePod.UID = "third" }},
		{"change retained storage", func(r *task.Record) { r.WorkspacePod.WorkspaceUID = "foreign" }},
		{"forget reconciled tools", func(r *task.Record) { r.PodToolRecovery = nil }},
		{"rewrite reconciled tool", func(r *task.Record) { r.PodToolRecovery["first"][0].ID = "other" }},
		{"undo confirmation", func(r *task.Record) { r.PodToolRecovery["first"][0].Confirmed = false }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			now := time.Now()
			s, r := executionClaimFixture(now)
			response, err := s.apply(claimUpdate(r), now)
			if err != nil {
				t.Fatal(err)
			}
			original := response.privateExecution()
			original.WorkspacePod = &task.PodIdentity{Name: "pod", UID: "second", WorkspaceUID: "pvc"}
			original.PodRestarts = []task.FailedPod{{Name: "pod", UID: "first", WorkspaceUID: "pvc"}}
			original.PodToolRecovery = map[string][]task.InterruptedTool{"first": {{ID: "call", Name: "bash", Attempted: true, Confirmed: true}}}
			stored := clone(original)
			stored.Claim.Secret = ""
			s.Executions[stored.ID] = stored
			response, err = s.apply(claimUpdate(original), now)
			if err != nil {
				t.Fatal("valid evidence cannot be saved", err)
			}
			original = response.privateExecution()
			next := clone(original)
			next.Claim.Secret = original.Claim.Secret
			tt.change(&next)
			if _, err := s.apply(claimUpdate(next), now); !errors.Is(err, task.ErrInvalid) {
				t.Fatalf("unsafe update accepted: %v", err)
			}
			if s.Executions[original.ID].WorkspacePod.UID != "second" || len(s.Executions[original.ID].PodRestarts) != 1 {
				t.Fatal("rejected update changed stored recovery")
			}
		})
	}
}

func TestExecutionUpdateAcceptsReconciledPodReplacement(t *testing.T) {
	now := time.Now()
	s, r := executionClaimFixture(now)
	response, err := s.apply(claimUpdate(r), now)
	if err != nil {
		t.Fatal(err)
	}
	current := response.privateExecution()
	save := func() {
		t.Helper()
		response, err := s.apply(claimUpdate(current), now)
		if err != nil {
			t.Fatal(err)
		}
		current = response.privateExecution()
	}
	current.WorkspacePod = &task.PodIdentity{Name: "pod", UID: "first", WorkspaceUID: "pvc"}
	save()
	current.PodRestarts = []task.FailedPod{*current.WorkspacePod}
	save()
	current.PodToolRecovery = map[string][]task.InterruptedTool{"first": nil}
	current.Claim.ExpectedLastHeartbeat = "2026-12-05T00:00:00Z"
	save()
	current.WorkspacePod = &task.PodIdentity{Name: "pod", UID: "second", WorkspaceUID: "pvc"}
	save()
	if s.Executions[r.ID].WorkspacePod.UID != "second" {
		t.Fatal("reconciled replacement not saved")
	}
}
