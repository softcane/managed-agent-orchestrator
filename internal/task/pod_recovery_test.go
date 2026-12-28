package task

import (
	"context"
	"fmt"
	"testing"
)

type restartingCompute struct {
	observedCompute
	store     *testStore
	restarted []string
}

func (c *restartingCompute) RestartPod(_ context.Context, record Record, failed FailedPod) error {
	if record.Revision != c.store.record.Revision {
		return fmt.Errorf("restart used stale intent")
	}
	if len(c.store.record.PodRestarts) == 0 || c.store.record.PodRestarts[len(c.store.record.PodRestarts)-1] != failed {
		return fmt.Errorf("restart intent not saved")
	}
	c.restarted = append(c.restarted, failed.UID)
	return nil
}

func TestFailedPodRecoveryPreservesExecutionAndBoundsRestarts(t *testing.T) {
	record := executionRecord()
	record.Workflow.Binding.Mode = OrchestratorManaged
	record.SandboxUID = "sandbox"
	record.ComputeAttempted = true
	record.ClaimAcknowledged = true
	store := &testStore{record: record}
	runtime := &testRuntime{observation: Observation{Connected: true}}
	compute := &restartingCompute{store: store}
	advance := func() {
		t.Helper()
		e, err := NewEngine(store, runtime, compute)
		if err != nil {
			t.Fatal(err)
		}
		if err = e.AdvanceTemporal(t.Context(), record.Namespace, record.ID); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= 4; i++ {
		compute.observation = SandboxObservation{UID: "sandbox", Issue: SandboxContainerTerminated, FailedPod: &FailedPod{Name: "pod", UID: fmt.Sprint(i), WorkspaceUID: "pvc"}}
		advance()
		if i <= 3 {
			if len(compute.restarted) != i-1 {
				t.Fatal("mutated before durable intent transition")
			}
			advance()
			if len(compute.restarted) != i || store.record.RuntimeTerminal {
				t.Fatal("saved restart did not recover")
			}
		}
	}
	if store.record.State != Held || store.record.RuntimeTerminal || store.record.Reason != "sandbox_restart_limit_reached" {
		t.Fatal("repeated crashes did not leave the running state")
	}
	if runtime.creates != 0 || runtime.claims != 0 || runtime.closes != 0 || store.record.SessionID != record.SessionID || store.record.SandboxUID != record.SandboxUID {
		t.Fatal("Pod recovery changed native or Sandbox identity")
	}
}

func TestFailedEphemeralPodRequestsExistingRecovery(t *testing.T) {
	record := executionRecord()
	record.Workflow.Binding.Mode = OrchestratorManaged
	record.SandboxUID = "sandbox"
	store := &testStore{record: record}
	compute := &observedCompute{observation: SandboxObservation{UID: "sandbox", FailedPod: &FailedPod{Name: "pod", UID: "failed"}}}
	engine, err := NewEngine(store, &testRuntime{observation: Observation{Connected: true}}, compute)
	if err != nil {
		t.Fatal(err)
	}
	if err = engine.AdvanceTemporal(t.Context(), record.Namespace, record.ID); err != nil {
		t.Fatal(err)
	}
	if !store.record.RuntimeTerminal || store.record.Reason != "sandbox_container_terminated" {
		t.Fatal("dead ephemeral Pod remained active")
	}
}

type interruptedRuntime struct {
	testRuntime
	store        *testStore
	posts        int
	accepted     bool
	loseResponse bool
}

func (*interruptedRuntime) PreparePodRecovery(context.Context, CreateRequest, string, Claim) (PodRecoverySnapshot, error) {
	return PodRecoverySnapshot{Tools: []InterruptedTool{{ID: "call", Name: "bash"}}, LastHeartbeat: "2026-12-03T19:00:00Z"}, nil
}
func (r *interruptedRuntime) InterruptedToolSettled(context.Context, CreateRequest, string, Claim, InterruptedTool) (bool, error) {
	return r.accepted, nil
}
func (r *interruptedRuntime) ReportInterruptedTool(_ context.Context, _ CreateRequest, _ string, _ Claim, call InterruptedTool) error {
	if saved := r.store.record.PodToolRecovery["failed"][0]; !saved.Attempted || saved.ID != call.ID {
		return fmt.Errorf("reply intent was not saved")
	}
	r.posts++
	if !r.loseResponse {
		r.accepted = true
	}
	return ErrUnknown // The accepted-response-loss case must recover from history.
}
func TestInterruptedToolSettlesBeforeReplacementWithoutBlindRetry(t *testing.T) {
	for _, lost := range []bool{false, true} {
		t.Run(fmt.Sprint(lost), func(t *testing.T) {
			record := executionRecord()
			record.Workflow.Binding.Mode = OrchestratorManaged
			record.SandboxUID = "sandbox"
			record.ComputeAttempted = true
			record.ClaimAcknowledged = true
			store := &testStore{record: record}
			runtime := &interruptedRuntime{store: store, loseResponse: lost}
			compute := &restartingCompute{store: store}
			compute.observation = SandboxObservation{UID: "sandbox", FailedPod: &FailedPod{Name: "pod", UID: "failed", WorkspaceUID: "pvc"}}
			for range 5 {
				e, err := NewEngine(store, runtime, compute)
				if err != nil {
					t.Fatal(err)
				}
				if err = e.AdvanceTemporal(t.Context(), record.Namespace, record.ID); err != nil {
					t.Fatal(err)
				}
				if len(compute.restarted) > 0 && store.record.Claim.ExpectedLastHeartbeat != "2026-12-03T19:00:00Z" {
					t.Fatal("replacement lost lease fence")
				}
				if len(compute.restarted) > 0 && !runtime.accepted {
					t.Fatal("replacement started with unresolved native call")
				}
			}
			if runtime.posts != 1 {
				t.Fatalf("interruption result posts=%d, want one", runtime.posts)
			}
			if lost && (store.record.State != Held || len(compute.restarted) != 0) {
				t.Fatal("unconfirmed reply did not hold recovery")
			}
			if lost {
				runtime.accepted = true
				for range 2 {
					e, err := NewEngine(store, runtime, compute)
					if err != nil {
						t.Fatal(err)
					}
					if err = e.AdvanceTemporal(t.Context(), record.Namespace, record.ID); err != nil {
						t.Fatal(err)
					}
				}
				if len(compute.restarted) == 0 || runtime.posts != 1 {
					t.Fatal("late receipt did not release replacement without reposting")
				}
			}
			if !lost && len(compute.restarted) == 0 {
				t.Fatal("confirmed interrupted call did not release replacement")
			}
		})
	}
}

func TestDeletedPodReconcilesLeaseBeforeReplacementCanRun(t *testing.T) {
	for _, claim := range []string{"pvc", "foreign-pvc"} {
		t.Run(claim, func(t *testing.T) {
			record := executionRecord()
			record.Workflow.Binding.Mode = OrchestratorManaged
			record.SandboxUID = "sandbox"
			record.ComputeAttempted = true
			record.ClaimAcknowledged = true
			record.WorkspacePod = &PodIdentity{Name: "pod", UID: "failed", WorkspaceUID: "pvc"}
			store := &testStore{record: record}
			runtime := &interruptedRuntime{store: store}
			compute := &restartingCompute{store: store}
			compute.observation = SandboxObservation{UID: "sandbox", Ready: true, Pod: &PodIdentity{Name: "pod", UID: "replacement", WorkspaceUID: claim}}
			for range 7 {
				engine, err := NewEngine(store, runtime, compute)
				if err != nil {
					t.Fatal(err)
				}
				if err := engine.AdvanceTemporal(t.Context(), record.Namespace, record.ID); err != nil {
					t.Fatal(err)
				}
				if store.record.WorkspacePod.UID == "replacement" && !runtime.accepted {
					t.Fatal("replacement released before interrupted tool reconciliation")
				}
			}
			if claim != "pvc" {
				if store.record.State != Held || runtime.posts != 0 {
					t.Fatal("foreign workspace accepted for replacement")
				}
				return
			}
			if store.record.WorkspacePod.UID != "replacement" || runtime.posts != 1 || store.record.Claim.ExpectedLastHeartbeat == "" {
				t.Fatal("direct Pod deletion did not reconcile and resume the existing lease")
			}
			if runtime.creates != 0 || runtime.claims != 0 || store.record.SessionID != record.SessionID || len(store.record.PodRestarts) != 1 {
				t.Fatal("replacement changed native work or repeated recovery")
			}
		})
	}
}

func TestDirectPodDeletionsShareTheRecoveryLimit(t *testing.T) {
	record := executionRecord()
	record.Workflow.Binding.Mode = OrchestratorManaged
	record.SandboxUID = "sandbox"
	record.ComputeAttempted = true
	record.ClaimAcknowledged = true
	record.WorkspacePod = &PodIdentity{Name: "pod", UID: "original", WorkspaceUID: "pvc"}
	store := &testStore{record: record}
	runtime := &testRuntime{observation: Observation{Connected: true}}
	compute := &restartingCompute{store: store}
	for i := 1; i <= 4; i++ {
		compute.observation = SandboxObservation{UID: "sandbox", Ready: true, Pod: &PodIdentity{Name: "pod", UID: fmt.Sprint(i), WorkspaceUID: "pvc"}}
		for range 2 {
			e, err := NewEngine(store, runtime, compute)
			if err != nil {
				t.Fatal(err)
			}
			if err := e.AdvanceTemporal(t.Context(), record.Namespace, record.ID); err != nil {
				t.Fatal(err)
			}
		}
		if i <= 3 && store.record.WorkspacePod.UID != fmt.Sprint(i) {
			t.Fatal("replacement did not advance after saved recovery")
		}
	}
	if store.record.State != Held || store.record.Reason != "sandbox_restart_limit_reached" || store.record.WorkspacePod.UID != "3" || len(store.record.PodRestarts) != 3 {
		t.Fatal("external Pod deletion bypassed the recovery limit")
	}
	if runtime.creates != 0 || runtime.claims != 0 {
		t.Fatal("external deletion duplicated native work")
	}
}
