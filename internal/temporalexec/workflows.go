// Package temporalexec sequences task execution through Temporal. Workflow
// histories contain only application identities and compact state projections.
package temporalexec

import (
	"fmt"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/temporalstate"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// Stable workflow and message names are part of the durable history contract.
const (
	TaskWorkflowName = "orchestrator.task.v4"
	WorkWorkflowName = "orchestrator.work-item.v4"
	WakeSignal       = "commands-ready"
	StateQuery       = "state"
	activityControl  = "orchestrator.control"
	activitySnapshot = "orchestrator.snapshot"
	activityExpire   = "orchestrator.expire"
	activityAdvance  = "orchestrator.advance-member"
	activityTools    = "orchestrator.process-tools"
	activityReply    = "orchestrator.reply"
	activityDeliver  = "orchestrator.deliver"
	activityCleanup  = "orchestrator.cleanup-member"
	activityFinalize = "orchestrator.finalize"
	activityArchive  = "orchestrator.archive"
)

// TaskInput carries encrypted workflow-owned state only at start and rollover.
// Episode is carried over so child IDs remain unique across Continue-As-New.
type TaskInput struct {
	State                  *temporalstate.State `json:"state,omitempty"`
	InspectionRetention    bool                 `json:"inspection_retention,omitempty"`
	InspectionCleanupSweep int64                `json:"inspection_cleanup_sweep,omitempty"`
	ContractVersion        string               `json:"contract_version,omitempty"`
	NextMember             int                  `json:"next_member,omitempty"`
	MemberPageEnd          int                  `json:"member_page_end,omitempty"`
	Namespace              string               `json:"namespace"`
	TaskID                 string               `json:"task_id"`
	ActivityQueue          string               `json:"activity_queue"`
	Episode                int64                `json:"episode"`
	PollInterval           time.Duration        `json:"poll_interval"`
	RolloverAfter          int                  `json:"rollover_after"`
}

// MemberInput identifies one bounded execution episode of a logical assignment.
type MemberInput struct {
	Purge       bool       `json:"purge,omitempty"`
	Task        TaskInput  `json:"task"`
	MemberID    string     `json:"member_id"`
	ExecutionID string     `json:"execution_id"`
	Cleanup     bool       `json:"cleanup"`
	Deadline    *time.Time `json:"deadline,omitempty"`
}

// Control is a projection of durable commands applied by an Activity.
type Control struct {
	Paused      bool  `json:"paused"`
	Cancelled   bool  `json:"cancelled"`
	LastCommand int64 `json:"last_command"`
}

// MemberRef identifies the exact attempt a bounded child may advance.
type MemberRef struct {
	Purge       bool   `json:"purge,omitempty"`
	ID          string `json:"id"`
	ExecutionID string `json:"execution_id"`
	Cleanup     bool   `json:"cleanup"`
}

// Snapshot describes eligible work without copying encrypted graph content into history.
type Snapshot struct {
	WaitingForCleanupIdentity bool        `json:"waiting_for_cleanup_identity,omitempty"`
	CommandRevision           int64       `json:"command_revision"`
	WaitForCommand            bool        `json:"wait_for_command,omitempty"`
	KeepOpen                  bool        `json:"keep_open,omitempty"`
	LogicalTerminal           bool        `json:"logical_terminal,omitempty"`
	NextMember                int         `json:"next_member,omitempty"`
	MemberPageEnd             int         `json:"member_page_end,omitempty"`
	Deadline                  time.Time   `json:"deadline"`
	Members                   []MemberRef `json:"members"`
	Closed                    bool        `json:"closed"`
	Completed                 bool        `json:"completed"`
	Stopping                  bool        `json:"stopping"`
	Revision                  int64       `json:"revision"`
}

// State is a best-effort query projection; application records remain the evidence store.
type State struct {
	Episode     int64 `json:"episode"`
	Revision    int64 `json:"revision"`
	LastCommand int64 `json:"last_command"`
	Paused      bool  `json:"paused"`
	Stopping    bool  `json:"stopping"`
}

// TaskWorkflow owns sequencing. Each child performs one bounded member episode;
// rollover only occurs after every child has settled. Signals are wake hints:
// their durable command records are scanned on every run, including after rollover.
func TaskWorkflow(ctx workflow.Context, input TaskInput) error {
	if input.State != nil {
		if err := temporalstate.Register(ctx, input.State); err != nil {
			return err
		}
	}
	if input.Namespace == "" || input.TaskID == "" || input.Episode < 0 {
		return temporal.NewNonRetryableApplicationError("invalid task identity", "invalid", nil)
	}
	if input.PollInterval <= 0 {
		input.PollInterval = 2 * time.Second
	}
	if input.RolloverAfter <= 0 {
		input.RolloverAfter = 128
	}
	ctx = activityContext(ctx, input.ActivityQueue)
	wake := workflow.GetSignalChannel(ctx, WakeSignal)
	state := State{Episode: input.Episode}
	if err := workflow.SetQueryHandler(ctx, StateQuery, func() (State, error) { return state, nil }); err != nil {
		return err
	}
	for round := 0; ; round++ {
		operation := input
		operation.State = nil
		var control Control
		if err := workflow.ExecuteActivity(ctx, activityControl, operation).Get(ctx, &control); err != nil {
			if round+1 >= input.RolloverAfter || workflow.GetInfo(ctx).GetContinueAsNewSuggested() {
				return continueTask(ctx, input)
			}
			if err := waitForWake(ctx, wake, input.PollInterval); err != nil {
				return err
			}
			continue
		}
		state.LastCommand, state.Paused = control.LastCommand, control.Paused
		var snapshot Snapshot
		if err := workflow.ExecuteActivity(ctx, activitySnapshot, operation).Get(ctx, &snapshot); err != nil {
			if round+1 >= input.RolloverAfter || workflow.GetInfo(ctx).GetContinueAsNewSuggested() {
				return continueTask(ctx, input)
			}
			if err := waitForWake(ctx, wake, input.PollInterval); err != nil {
				return err
			}
			continue
		}
		state.Revision = snapshot.Revision
		state.Stopping = control.Cancelled || snapshot.Stopping || snapshot.Completed
		if deadlineReached(ctx, snapshot.Deadline) && !state.Stopping {
			if err := workflow.ExecuteActivity(ctx, activityExpire, operation).Get(ctx, nil); err != nil && ctx.Err() != nil {
				return ctx.Err()
			}
			if round+1 >= input.RolloverAfter {
				return continueTask(ctx, input)
			}
			if err := waitForWake(ctx, wake, input.PollInterval); err != nil {
				return err
			}
			continue
		}
		if snapshot.WaitForCommand &&
			workflow.GetVersion(ctx, "idle-command-wait", workflow.DefaultVersion, 1) == 1 {
			// A wake may already be buffered from a command saved after Control
			// ran. Consume it here and start a fresh Control before waiting again.
			deadline := snapshot.Deadline
			if snapshot.LogicalTerminal {
				deadline = time.Time{}
			}
			if err := waitForStateCommand(ctx, input.State, snapshot.CommandRevision, wake, deadline); err != nil {
				return err
			}
			if round+1 >= input.RolloverAfter || workflow.GetInfo(ctx).GetContinueAsNewSuggested() {
				return continueTask(ctx, input)
			}
			continue
		}
		if snapshot.Closed {
			if !snapshot.KeepOpen || !snapshot.LogicalTerminal {
				if err := workflow.ExecuteActivity(ctx, activityFinalize, operation).Get(ctx, nil); err == nil && !snapshot.KeepOpen {
					if input.State != nil {
						if err := workflow.ExecuteActivity(ctx, activityArchive, operation).Get(ctx, nil); err != nil {
							if round+1 >= input.RolloverAfter || workflow.GetInfo(ctx).GetContinueAsNewSuggested() {
								return continueTask(ctx, input)
							}
							if err := waitForWake(ctx, wake, input.PollInterval); err != nil {
								return err
							}
							continue
						}
					}
					if err := workflow.Await(ctx, func() bool { return workflow.AllHandlersFinished(ctx) }); err != nil {
						return err
					}
					return nil
				}
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if round+1 >= input.RolloverAfter || workflow.GetInfo(ctx).GetContinueAsNewSuggested() {
				return continueTask(ctx, input)
			}
			if err := waitForWake(ctx, wake, input.PollInterval); err != nil {
				return err
			}
			continue
		}
		memberDeadline := &snapshot.Deadline

		children := make([]workflow.ChildWorkflowFuture, 0, len(snapshot.Members))
		for _, member := range snapshot.Members {
			childCtx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
				WorkflowID:          fmt.Sprintf("%s/work/%s/%d", workflow.GetInfo(ctx).WorkflowExecution.ID, member.ExecutionID, input.Episode),
				ParentClosePolicy:   enumspb.PARENT_CLOSE_POLICY_REQUEST_CANCEL,
				WaitForCancellation: true,
				WorkflowTaskTimeout: 30 * time.Second,
				RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
			})
			children = append(children, workflow.ExecuteChildWorkflow(childCtx, WorkWorkflowName, MemberInput{
				Task: operation, MemberID: member.ID, ExecutionID: member.ExecutionID,
				Cleanup: state.Stopping || control.Paused || member.Cleanup, Deadline: memberDeadline, Purge: member.Purge,
			}))
		}
		if !state.Stopping && len(children) > 0 {
			if err := awaitDeadlineOrChildren(ctx, operation, snapshot.Deadline, children); err != nil {
				return err
			}
		} else {
			for _, child := range children {
				// A failed episode is re-observed; domain ledgers guard dispatch.
				if err := child.Get(ctx, nil); err != nil && ctx.Err() != nil {
					return ctx.Err()
				}
			}
		}
		if !control.Paused && !state.Stopping && (!deadlineReached(ctx, snapshot.Deadline)) {
			if err := workflow.ExecuteActivity(ctx, activityReply, operation).Get(ctx, nil); err != nil && ctx.Err() != nil {
				return ctx.Err()
			}
			if !deadlineReached(ctx, snapshot.Deadline) {
				if err := workflow.ExecuteActivity(ctx, activityDeliver, operation).Get(ctx, nil); err != nil && ctx.Err() != nil {
					return ctx.Err()
				}
			}
		}
		input.Episode++
		input.NextMember, input.MemberPageEnd = snapshot.NextMember, snapshot.MemberPageEnd
		if snapshot.NextMember == 0 {
			input.InspectionCleanupSweep++
		}
		state.Episode = input.Episode
		// Drain wake hints before closing the run. A signal racing this drain is
		// harmless: command payloads live in workflow-owned state carried into the next run.
		var hint struct{}
		for wake.ReceiveAsync(&hint) {
		}
		if round+1 >= input.RolloverAfter || workflow.GetInfo(ctx).GetContinueAsNewSuggested() {
			return continueTask(ctx, input)
		}
		delay := input.PollInterval
		// A new snapshot reports that all remaining cleanup is waiting for
		// identity readback. Finish the current page sweep before slowing down.
		// Old recorded snapshots omit the flag and replay the original cadence.
		if snapshot.WaitingForCleanupIdentity && snapshot.NextMember == 0 {
			delay = max(delay, 30*time.Second)
		}
		if !state.Stopping && !snapshot.Deadline.IsZero() {
			delay = min(delay, snapshot.Deadline.Sub(workflow.Now(ctx)))
		}
		if err := waitForWake(ctx, wake, delay); err != nil {
			return err
		}
	}
}

func deadlineReached(ctx workflow.Context, deadline time.Time) bool {
	return !deadline.IsZero() && !workflow.Now(ctx).Before(deadline)
}

func awaitDeadlineOrChildren(ctx workflow.Context, input TaskInput, deadline time.Time, children []workflow.ChildWorkflowFuture) error {
	timerCtx, cancel := workflow.WithCancel(ctx)
	defer cancel()
	timer := workflow.NewTimer(timerCtx, deadline.Sub(workflow.Now(ctx)))
	selector := workflow.NewSelector(ctx)
	remaining := len(children)
	for _, child := range children {
		selector.AddFuture(child, func(workflow.Future) { remaining-- })
	}
	selector.AddFuture(timer, func(f workflow.Future) {
		if f.Get(ctx, nil) == nil {
			// Do not abandon any in-flight operation. Adapters fence dispatch at
			// the deadline and remain responsible for definitive cleanup.
			_ = workflow.ExecuteActivity(ctx, activityExpire, input).Get(ctx, nil)
		}
	})
	for remaining > 0 && ctx.Err() == nil {
		selector.Select(ctx)
	}
	return ctx.Err()
}

// WorkItemWorkflow has no session-lifetime timeout: each invocation does bounded
// operations and returns, while the logical assignment survives in application state.
func WorkItemWorkflow(ctx workflow.Context, input MemberInput) error {
	ctx = activityContext(ctx, input.Task.ActivityQueue)
	if input.Cleanup {
		return workflow.ExecuteActivity(ctx, activityCleanup, input).Get(ctx, nil)
	}
	if input.Deadline != nil && deadlineReached(ctx, *input.Deadline) {
		return nil
	}
	if err := workflow.ExecuteActivity(ctx, activityAdvance, input).Get(ctx, nil); err != nil {
		return err
	}
	if input.Deadline != nil && deadlineReached(ctx, *input.Deadline) {
		return nil
	}
	return workflow.ExecuteActivity(ctx, activityTools, input).Get(ctx, nil)
}

func activityContext(ctx workflow.Context, queue string) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		TaskQueue:              queue,
		StartToCloseTimeout:    75 * time.Second,
		ScheduleToCloseTimeout: 3 * time.Minute,
		RetryPolicy:            &temporal.RetryPolicy{InitialInterval: time.Second, MaximumInterval: 5 * time.Second, MaximumAttempts: 3},
		WaitForCancellation:    true,
	})
}

func waitForCommand(ctx workflow.Context, wake workflow.ReceiveChannel, deadline time.Time) error {
	var hint struct{}
	if wake.ReceiveAsync(&hint) {
		return nil
	}
	if !deadline.IsZero() {
		return waitForWake(ctx, wake, deadline.Sub(workflow.Now(ctx)))
	}
	if err := workflow.Await(ctx, func() bool { return wake.Len() > 0 }); err != nil {
		return err
	}
	wake.ReceiveAsync(&hint)
	return nil
}

func waitForWake(ctx workflow.Context, wake workflow.ReceiveChannel, delay time.Duration) error {
	timerCtx, cancel := workflow.WithCancel(ctx)
	defer cancel()
	selector := workflow.NewSelector(ctx)
	selector.AddFuture(workflow.NewTimer(timerCtx, delay), func(workflow.Future) {})
	selector.AddReceive(wake, func(channel workflow.ReceiveChannel, _ bool) { var hint struct{}; channel.Receive(ctx, &hint) })
	selector.Select(ctx)
	return ctx.Err()
}

func continueTask(ctx workflow.Context, input TaskInput) error {
	if err := workflow.Await(ctx, func() bool { return workflow.AllHandlersFinished(ctx) }); err != nil {
		return err
	}
	return workflow.NewContinueAsNewError(ctx, TaskWorkflowName, input)
}
func waitForStateCommand(ctx workflow.Context, state *temporalstate.State, observedRevision int64, wake workflow.ReceiveChannel, deadline time.Time) error {
	if state == nil {
		return waitForCommand(ctx, wake, deadline)
	}
	changed := func() bool { return state.Durable.Revision != observedRevision }
	if deadline.IsZero() {
		return workflow.Await(ctx, changed)
	}
	_, err := workflow.AwaitWithTimeout(ctx, max(time.Duration(0), deadline.Sub(workflow.Now(ctx))), changed)
	return err
}
