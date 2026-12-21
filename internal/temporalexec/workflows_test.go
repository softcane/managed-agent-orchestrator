package temporalexec

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
)

func TestTaskWorkflowCompletesOnlyAfterCleanup(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	var advances, cleanups, finalizes int
	registerWorkflowFixture(env,
		func(context.Context, TaskInput) (Control, error) { return Control{}, nil },
		func(context.Context, TaskInput) (Snapshot, error) {
			return Snapshot{Members: []MemberRef{{ID: "work", ExecutionID: "attempt-1"}}, Completed: advances > 0, Closed: cleanups > 0}, nil
		},
		func(context.Context, MemberInput) error { advances++; return nil },
		func(context.Context, MemberInput) error { cleanups++; return nil },
		func(context.Context, TaskInput) error { finalizes++; return nil })
	env.ExecuteWorkflow(TaskWorkflow, TaskInput{Namespace: "ns", TaskID: "task", PollInterval: time.Second})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if advances != 1 || cleanups != 1 || finalizes != 1 {
		t.Fatalf("advance=%d cleanup=%d finalize=%d", advances, cleanups, finalizes)
	}
}

func TestTaskWorkflowBacksOffUnknownCleanupIdentity(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	start := env.Now()
	var cleanups atomic.Int64
	registerWorkflowFixture(env,
		func(context.Context, TaskInput) (Control, error) { return Control{Cancelled: true}, nil },
		func(context.Context, TaskInput) (Snapshot, error) {
			if cleanups.Load() == 3 {
				return Snapshot{Closed: true, Stopping: true}, nil
			}
			return Snapshot{Members: []MemberRef{{ID: "work", ExecutionID: "attempt", Cleanup: true}}, Stopping: true, WaitingForCleanupIdentity: true}, nil
		},
		func(context.Context, MemberInput) error { return nil },
		func(context.Context, MemberInput) error { cleanups.Add(1); return nil },
		func(context.Context, TaskInput) error { return nil },
	)
	env.RegisterDelayedCallback(func() {
		if cleanups.Load() != 1 {
			t.Errorf("unexpected repeated cleanup: %d attempts", cleanups.Load())
		}
	}, 15*time.Second)
	env.ExecuteWorkflow(TaskWorkflow, TaskInput{Namespace: "ns", TaskID: "task", PollInterval: time.Second})
	if err := env.GetWorkflowError(); err != nil || env.Now().Sub(start) < time.Minute || cleanups.Load() != 3 {
		t.Fatalf("cleanup reconciliation: attempts=%d elapsed=%s err=%v", cleanups.Load(), env.Now().Sub(start), err)
	}
}

func TestTaskWorkflowPauseWaitsAndWakeResumes(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	paused := true
	var advances, cleanups int
	registerWorkflowFixture(env,
		func(context.Context, TaskInput) (Control, error) { return Control{Paused: paused}, nil },
		func(context.Context, TaskInput) (Snapshot, error) {
			if paused && cleanups > 0 {
				return Snapshot{}, nil
			}
			return Snapshot{Members: []MemberRef{{ID: "work", ExecutionID: "attempt-1"}}, Closed: advances > 0}, nil
		},
		func(context.Context, MemberInput) error { advances++; return nil },
		func(context.Context, MemberInput) error { cleanups++; return nil },
		func(context.Context, TaskInput) error { return nil })
	env.RegisterDelayedCallback(func() {
		if advances != 0 {
			t.Error("paused task admitted work")
		}
		paused = false
		env.SignalWorkflow(WakeSignal, struct{}{})
	}, 24*time.Hour)
	env.ExecuteWorkflow(TaskWorkflow, TaskInput{Namespace: "ns", TaskID: "task", PollInterval: 48 * time.Hour})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if advances != 1 || cleanups != 1 {
		t.Fatalf("advance=%d cleanup=%d", advances, cleanups)
	}
}

func TestTaskWorkflowRolloverJoinsChildrenAndPreservesEpisode(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	var advances atomic.Int64
	registerWorkflowFixture(env,
		func(context.Context, TaskInput) (Control, error) { return Control{LastCommand: 7}, nil },
		func(context.Context, TaskInput) (Snapshot, error) {
			return Snapshot{Members: []MemberRef{{ID: "worker", ExecutionID: "attempt-2"}, {ID: "coordinator", ExecutionID: "attempt-3"}}}, nil
		},
		func(context.Context, MemberInput) error { advances.Add(1); return nil },
		func(context.Context, MemberInput) error { return nil },
		func(context.Context, TaskInput) error { return nil })
	env.ExecuteWorkflow(TaskWorkflow, TaskInput{Namespace: "ns", TaskID: "task", Episode: 8, RolloverAfter: 1})
	var rollover *workflow.ContinueAsNewError
	if !errors.As(env.GetWorkflowError(), &rollover) {
		t.Fatalf("wanted continue-as-new, got %v", env.GetWorkflowError())
	}
	if advances.Load() != 2 {
		t.Fatalf("continued before all children: %d", advances.Load())
	}
	if rollover.WorkflowType.Name != TaskWorkflowName {
		t.Fatalf("wrong continuation %s", rollover.WorkflowType.Name)
	}
}

func TestWorkItemWorkflowUnresolvedDoesNotProcessTools(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	var tools, advances int
	env.RegisterActivityWithOptions(func(context.Context, MemberInput) error {
		advances++
		return temporal.NewNonRetryableApplicationError("unresolved", "unresolved", nil)
	}, activity.RegisterOptions{Name: activityAdvance})
	env.RegisterActivityWithOptions(func(context.Context, MemberInput) error { tools++; return nil }, activity.RegisterOptions{Name: activityTools})
	env.ExecuteWorkflow(WorkItemWorkflow, MemberInput{Task: TaskInput{Namespace: "ns", TaskID: "task"}, MemberID: "worker", ExecutionID: "attempt-1"})
	if env.GetWorkflowError() == nil || advances != 1 || tools != 0 {
		t.Fatalf("error=%v advances=%d tools=%d", env.GetWorkflowError(), advances, tools)
	}
}

func TestTaskWorkflowOutageStillBoundsHistory(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(func(context.Context, TaskInput) (Control, error) {
		return Control{}, temporal.NewNonRetryableApplicationError("store unavailable", "unavailable", nil)
	}, activity.RegisterOptions{Name: activityControl})
	env.ExecuteWorkflow(TaskWorkflow, TaskInput{Namespace: "ns", TaskID: "task", RolloverAfter: 2, PollInterval: time.Hour})
	var rollover *workflow.ContinueAsNewError
	if !errors.As(env.GetWorkflowError(), &rollover) {
		t.Fatalf("outage must continue as new: %v", env.GetWorkflowError())
	}
}

func TestTaskWorkflowFinalizeOutageDoesNotLoseSupervisor(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	var finalizes int
	registerWorkflowFixture(env,
		func(context.Context, TaskInput) (Control, error) { return Control{}, nil },
		func(context.Context, TaskInput) (Snapshot, error) { return Snapshot{Closed: true}, nil },
		func(context.Context, MemberInput) error { return nil },
		func(context.Context, MemberInput) error { return nil },
		func(context.Context, TaskInput) error {
			finalizes++
			if finalizes == 1 {
				return temporal.NewNonRetryableApplicationError("store unavailable", "unavailable", nil)
			}
			return nil
		})
	env.ExecuteWorkflow(TaskWorkflow, TaskInput{Namespace: "ns", TaskID: "task"})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if finalizes != 2 {
		t.Fatalf("finalization attempts %d", finalizes)
	}
}

func registerWorkflowFixture(env *testsuite.TestWorkflowEnvironment, control func(context.Context, TaskInput) (Control, error), snapshot func(context.Context, TaskInput) (Snapshot, error), advance, cleanup func(context.Context, MemberInput) error, finalize func(context.Context, TaskInput) error) {
	env.RegisterWorkflowWithOptions(WorkItemWorkflow, workflow.RegisterOptions{Name: WorkWorkflowName})
	env.RegisterActivityWithOptions(control, activity.RegisterOptions{Name: activityControl})
	env.RegisterActivityWithOptions(func(context.Context, TaskInput) error { return nil }, activity.RegisterOptions{Name: activityExpire})
	env.RegisterActivityWithOptions(snapshot, activity.RegisterOptions{Name: activitySnapshot})
	env.RegisterActivityWithOptions(advance, activity.RegisterOptions{Name: activityAdvance})
	env.RegisterActivityWithOptions(cleanup, activity.RegisterOptions{Name: activityCleanup})
	env.RegisterActivityWithOptions(finalize, activity.RegisterOptions{Name: activityFinalize})
	env.RegisterActivityWithOptions(func(context.Context, MemberInput) error { return nil }, activity.RegisterOptions{Name: activityTools})
	env.RegisterActivityWithOptions(func(context.Context, TaskInput) error { return nil }, activity.RegisterOptions{Name: activityReply})
	env.RegisterActivityWithOptions(func(context.Context, TaskInput) error { return nil }, activity.RegisterOptions{Name: activityDeliver})
}

func TestDeadlineContractWorkflowExpiresDuringChildAndWaitsForCleanup(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	deadline := env.Now().Add(5 * time.Second)
	var expired, cleaned atomic.Bool
	env.RegisterWorkflowWithOptions(func(ctx workflow.Context, member MemberInput) error {
		if member.Cleanup {
			return workflow.ExecuteActivity(activityContext(ctx, ""), activityCleanup, member).Get(ctx, nil)
		}
		return workflow.Sleep(ctx, 15*time.Second)
	}, workflow.RegisterOptions{Name: WorkWorkflowName})
	env.RegisterActivityWithOptions(func(context.Context, TaskInput) (Control, error) {
		return Control{Cancelled: expired.Load()}, nil
	}, activity.RegisterOptions{Name: activityControl})
	env.RegisterActivityWithOptions(func(context.Context, TaskInput) (Snapshot, error) {
		return Snapshot{Deadline: deadline, Stopping: expired.Load(), Closed: cleaned.Load(), Members: []MemberRef{{ID: "work", ExecutionID: "attempt"}}}, nil
	}, activity.RegisterOptions{Name: activitySnapshot})
	env.RegisterActivityWithOptions(func(context.Context, TaskInput) error {
		if cleaned.Load() {
			t.Error("cleanup preceded expiry")
		}
		expired.Store(true)
		return nil
	}, activity.RegisterOptions{Name: activityExpire})
	env.RegisterDelayedCallback(func() {
		if !expired.Load() {
			t.Error("deadline waited for the active child workflow")
		}
	}, 10*time.Second)
	env.RegisterActivityWithOptions(func(context.Context, MemberInput) error {
		cleaned.Store(true)
		return nil
	}, activity.RegisterOptions{Name: activityCleanup})
	env.RegisterActivityWithOptions(func(context.Context, TaskInput) error {
		if !cleaned.Load() {
			t.Error("workflow finalized without cleanup")
		}
		return nil
	}, activity.RegisterOptions{Name: activityFinalize})
	env.RegisterActivityWithOptions(func(context.Context, TaskInput) error {
		t.Error("post-deadline reply attempted")
		return nil
	}, activity.RegisterOptions{Name: activityReply})
	env.RegisterActivityWithOptions(func(context.Context, TaskInput) error {
		t.Error("post-deadline delivery attempted")
		return nil
	}, activity.RegisterOptions{Name: activityDeliver})
	env.ExecuteWorkflow(TaskWorkflow, TaskInput{ContractVersion: task.DeadlineContract, Namespace: "ns", TaskID: "task"})
	if err := env.GetWorkflowError(); err != nil || !expired.Load() || !cleaned.Load() {
		t.Fatalf("expiry or cleanup failed: expired=%v cleaned=%v error=%v", expired.Load(), cleaned.Load(), err)
	}
}

func TestDeadlineContractRolloverPreservesCursorAndOriginalDeadline(t *testing.T) {
	for _, contract := range []string{task.DeadlineContract, "v1alpha2"} {
		t.Run(contract, func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			deadline := env.Now().Add(10 * time.Second)
			registerWorkflowFixture(env,
				func(context.Context, TaskInput) (Control, error) { return Control{Paused: true}, nil },
				func(context.Context, TaskInput) (Snapshot, error) {
					return Snapshot{Deadline: deadline, NextMember: 32, MemberPageEnd: 300}, nil
				},
				func(context.Context, MemberInput) error { return nil },
				func(context.Context, MemberInput) error { return nil },
				func(context.Context, TaskInput) error { return nil })
			env.ExecuteWorkflow(TaskWorkflow, TaskInput{ContractVersion: contract, Namespace: "ns", TaskID: "task", RolloverAfter: 1})
			var rollover *workflow.ContinueAsNewError
			if !errors.As(env.GetWorkflowError(), &rollover) {
				t.Fatalf("wanted continue-as-new, got %v", env.GetWorkflowError())
			}
			var input TaskInput
			if err := converter.GetDefaultDataConverter().FromPayloads(rollover.Input, &input); err != nil {
				t.Fatal(err)
			}
			if input.Episode != 1 || input.NextMember != 32 || input.MemberPageEnd != 300 || input.ContractVersion != contract {
				t.Fatalf("continuation lost contract or scan position: %+v", input)
			}
			resumed := suite.NewTestWorkflowEnvironment()
			resumed.SetStartTime(deadline.Add(time.Second))
			var expired atomic.Bool
			resumed.RegisterActivityWithOptions(func(context.Context, TaskInput) (Control, error) {
				return Control{Paused: !expired.Load(), Cancelled: expired.Load()}, nil
			}, activity.RegisterOptions{Name: activityControl})
			resumed.RegisterActivityWithOptions(func(_ context.Context, next TaskInput) (Snapshot, error) {
				if next.NextMember != 32 || next.MemberPageEnd != 300 {
					t.Error("resume restarted the scan")
				}
				return Snapshot{Deadline: deadline, Closed: expired.Load(), Stopping: expired.Load()}, nil
			}, activity.RegisterOptions{Name: activitySnapshot})
			resumed.RegisterActivityWithOptions(func(context.Context, TaskInput) error {
				expired.Store(true)
				return nil
			}, activity.RegisterOptions{Name: activityExpire})
			resumed.RegisterActivityWithOptions(func(context.Context, TaskInput) error { return nil }, activity.RegisterOptions{Name: activityFinalize})
			// Allow the expired supervisor another observation to verify cleanup/finalization.
			input.RolloverAfter = 2
			resumed.ExecuteWorkflow(TaskWorkflow, input)
			if err := resumed.GetWorkflowError(); err != nil || !expired.Load() {
				t.Fatalf("resumed deadline not enforced while paused: expired=%v error=%v", expired.Load(), err)
			}

		})
	}
}

func TestInspectionSupervisorContinuesAcrossRolloverUntilPurge(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	var finalized atomic.Int64
	registerWorkflowFixture(env,
		func(context.Context, TaskInput) (Control, error) { return Control{Cancelled: true}, nil },
		func(context.Context, TaskInput) (Snapshot, error) {
			return Snapshot{Closed: true, Stopping: true, KeepOpen: true, LogicalTerminal: true}, nil
		},
		func(context.Context, MemberInput) error { return nil },
		func(context.Context, MemberInput) error { return nil },
		func(context.Context, TaskInput) error { finalized.Add(1); return nil },
	)
	input := TaskInput{Namespace: "ns", TaskID: "task", ContractVersion: task.DeadlineContract, InspectionRetention: true, RolloverAfter: 1}
	env.ExecuteWorkflow(TaskWorkflow, input)
	var rollover *workflow.ContinueAsNewError
	if !errors.As(env.GetWorkflowError(), &rollover) || finalized.Load() != 0 {
		t.Fatalf("retention closed its supervisor: finalizations=%d err=%v", finalized.Load(), env.GetWorkflowError())
	}
	if err := converter.GetDefaultDataConverter().FromPayloads(rollover.Input, &input); err != nil || !input.InspectionRetention {
		t.Fatalf("rollover lost inspection policy: %+v %v", input, err)
	}
	resumed := suite.NewTestWorkflowEnvironment()
	var purged atomic.Bool
	registerWorkflowFixture(resumed,
		func(context.Context, TaskInput) (Control, error) { return Control{Cancelled: true}, nil },
		func(context.Context, TaskInput) (Snapshot, error) {
			if purged.Load() {
				return Snapshot{Closed: true, Stopping: true, LogicalTerminal: true}, nil
			}
			return Snapshot{Stopping: true, LogicalTerminal: true, KeepOpen: true, Members: []MemberRef{
				{ID: "worker", ExecutionID: "previous-attempt", Cleanup: true, Purge: true},
			}}, nil
		},
		func(context.Context, MemberInput) error {
			t.Error("new work started during purge")
			return nil
		},
		func(_ context.Context, member MemberInput) error {
			if !member.Purge || member.ExecutionID != "previous-attempt" {
				t.Error("supervisor lost explicit purge target")
			}
			purged.Store(true)
			return nil
		},
		func(context.Context, TaskInput) error { finalized.Add(1); return nil },
	)
	input.RolloverAfter = 3
	resumed.ExecuteWorkflow(TaskWorkflow, input)
	if err := resumed.GetWorkflowError(); err != nil || finalized.Load() != 1 || !purged.Load() {
		t.Fatalf("purged workflow remained open: purged=%t finalizations=%d err=%v", purged.Load(), finalized.Load(), err)
	}
}

func TestInspectionCommandWaitDoesNotPoll(t *testing.T) {
	for _, terminal := range []bool{false, true} {
		name := "waiting for human"
		if terminal {
			name = "expired waiting for cleanup"
		}
		t.Run(name, func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			var controls, snapshots atomic.Int64
			var command atomic.Bool
			deadline := env.Now().Add(2 * time.Hour)
			if terminal {
				deadline = env.Now().Add(-time.Hour)
			}
			registerWorkflowFixture(env,
				func(context.Context, TaskInput) (Control, error) {
					controls.Add(1)
					return Control{Cancelled: terminal || command.Load()}, nil
				},
				func(context.Context, TaskInput) (Snapshot, error) {
					snapshots.Add(1)
					if command.Load() {
						return Snapshot{Closed: true, Stopping: true}, nil
					}
					return Snapshot{Deadline: deadline, Closed: terminal, Stopping: terminal, KeepOpen: true, LogicalTerminal: terminal, WaitForCommand: true}, nil
				},
				func(context.Context, MemberInput) error { return nil },
				func(context.Context, MemberInput) error { return nil },
				func(context.Context, TaskInput) error { return nil },
			)
			env.RegisterDelayedCallback(func() {
				if controls.Load() != 1 || snapshots.Load() != 1 {
					t.Errorf("idle supervisor polled: controls=%d snapshots=%d", controls.Load(), snapshots.Load())
				}
				command.Store(true)
				env.SignalWorkflow(WakeSignal, struct{}{})
			}, time.Hour)
			env.ExecuteWorkflow(TaskWorkflow, TaskInput{
				Namespace: "ns", TaskID: "task", InspectionRetention: true, ContractVersion: task.DeadlineContract,
				PollInterval: time.Second, RolloverAfter: 2,
			})
			if err := env.GetWorkflowError(); err != nil || controls.Load() != 2 {
				t.Fatalf("command did not wake supervisor: controls=%d err=%v", controls.Load(), err)
			}
		})
	}
}

func TestInspectionCommandWaitConsumesSignalBufferedDuringSnapshot(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	start := env.Now()
	var controlCalls atomic.Int64
	registerWorkflowFixture(env,
		func(context.Context, TaskInput) (Control, error) {
			controlCalls.Add(1)
			return Control{}, nil
		},
		func(context.Context, TaskInput) (Snapshot, error) {
			return Snapshot{Closed: true, Stopping: true}, nil
		},
		func(context.Context, MemberInput) error { return nil },
		func(context.Context, MemberInput) error { return nil },
		func(context.Context, TaskInput) error { return nil },
	)
	env.OnActivity(activitySnapshot, mock.Anything, mock.Anything).
		After(time.Second).Return(Snapshot{
		Deadline: start.Add(time.Hour), KeepOpen: true, WaitForCommand: true,
	}, nil).Once()
	env.OnActivity(activitySnapshot, mock.Anything, mock.Anything).
		Return(Snapshot{Closed: true, Stopping: true}, nil).Once()
	env.RegisterDelayedCallback(func() { env.SignalWorkflow(WakeSignal, struct{}{}) }, 500*time.Millisecond)
	env.ExecuteWorkflow(TaskWorkflow, TaskInput{
		Namespace: "ns", TaskID: "task", InspectionRetention: true, ContractVersion: task.DeadlineContract,
		PollInterval: 10 * time.Minute,
	})
	if err := env.GetWorkflowError(); err != nil || controlCalls.Load() != 2 || env.Now().Sub(start) >= time.Minute {
		t.Fatalf("in-round signal did not trigger prompt Control: calls=%d elapsed=%s err=%v", controlCalls.Load(), env.Now().Sub(start), err)
	}
}

func TestPausedCommandWaitUsesOriginalDeadline(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	deadline := env.Now().Add(time.Hour)
	var controls atomic.Int64
	var expired atomic.Bool
	env.RegisterActivityWithOptions(func(context.Context, TaskInput) (Control, error) {
		controls.Add(1)
		return Control{Paused: !expired.Load(), Cancelled: expired.Load()}, nil
	}, activity.RegisterOptions{Name: activityControl})
	env.RegisterActivityWithOptions(func(context.Context, TaskInput) (Snapshot, error) {
		return Snapshot{Deadline: deadline, WaitForCommand: !expired.Load(), KeepOpen: !expired.Load(), Closed: expired.Load(), Stopping: expired.Load()}, nil
	}, activity.RegisterOptions{Name: activitySnapshot})
	env.RegisterActivityWithOptions(func(context.Context, TaskInput) error {
		if controls.Load() != 2 {
			t.Errorf("paused workflow polled before expiry: %d rounds", controls.Load())
		}
		expired.Store(true)
		return nil
	}, activity.RegisterOptions{Name: activityExpire})
	env.RegisterActivityWithOptions(func(context.Context, TaskInput) error { return nil }, activity.RegisterOptions{Name: activityFinalize})
	env.ExecuteWorkflow(TaskWorkflow, TaskInput{
		Namespace: "ns", TaskID: "task", ContractVersion: task.DeadlineContract, PollInterval: time.Second,
	})
	if err := env.GetWorkflowError(); err != nil || !expired.Load() || env.Now().Before(deadline) {
		t.Fatalf("idle deadline did not expire: expired=%t ended=%s deadline=%s err=%v", expired.Load(), env.Now(), deadline, err)
	}
}
