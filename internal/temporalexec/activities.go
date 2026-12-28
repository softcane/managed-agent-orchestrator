package temporalexec

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/durable"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/telemetry"
	"github.com/softcane/managed-agent-orchestrator/internal/temporalstate"
	graph "github.com/softcane/managed-agent-orchestrator/internal/workflow"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

// Graph performs distinct, ledger-guarded operations. It must never call the
// an independent scheduling loop for a Temporal-owned task.
type Graph interface {
	Snapshot(context.Context, string, string) (graph.Record, error)
	AdvanceMember(context.Context, string, string, string, string) error
	ProcessTools(context.Context, string, string, string, string) error
	Reply(context.Context, string, string) error
	Deliver(context.Context, string, string) error
	CleanupMember(context.Context, string, string, string, string) error
	PurgeRetainedMember(context.Context, string, string, string, string) error
	WaitMember(context.Context, string, string, string, string) error
	SuspendUnstarted(context.Context, string, string, string, string) (bool, error)
	ClearUnstartedSuspensions(context.Context, string, string) error
	ReplaceMember(context.Context, string, string, string, string, string) error
	RequestStop(context.Context, string, string) error
	RequestExpiry(context.Context, string, string) error
	Finalize(context.Context, string, string) error
	Answer(context.Context, string, string, string, string, string, string) error
}

// Commands exposes only application-domain command and permission operations.
type Commands interface {
	Get(context.Context, string, string) (durable.Task, error)
	ApplyCommand(context.Context, string, string, string) error
	SetState(context.Context, string, string, string) error
	RegisterWork(context.Context, string, string, string, string, string, int64) error
	RevokeWork(context.Context, string, string, string, int64) error
	AttemptAllowed(context.Context, string, string, string, int64) error
	SystemExpire(context.Context, string, string) error
	RejectCommand(context.Context, string, string, string, string) error
}

// PrepareStop verifies the durable Git set before suspending live compute.
type PrepareStop interface {
	PrepareCleanup(context.Context, string, string, string, string) error
}

// FinalArchiver publishes final task evidence before workflow completion.
type FinalArchiver interface {
	ArchiveTask(context.Context, string, string) error
}

// Activities invokes independently guarded external operations.
type Activities struct {
	Archive     FinalArchiver
	Graph       Graph
	Commands    Commands
	Preparation PrepareStop
	Logger      *slog.Logger
}

// Register installs versioned workflows and separately registered operations.
// Use distinct workflow/activity workers by passing only the appropriate flag.
func Register(w worker.Worker, a *Activities, workflows, activities bool) {
	if workflows {
		w.RegisterWorkflowWithOptions(temporalstate.QueueWorkflow, workflow.RegisterOptions{Name: temporalstate.QueueWorkflowName, VersioningBehavior: workflow.VersioningBehaviorPinned})
		w.RegisterWorkflowWithOptions(TaskWorkflow, workflow.RegisterOptions{Name: TaskWorkflowName, VersioningBehavior: workflow.VersioningBehaviorPinned})
		w.RegisterWorkflowWithOptions(WorkItemWorkflow, workflow.RegisterOptions{Name: WorkWorkflowName, VersioningBehavior: workflow.VersioningBehaviorPinned})
		if a != nil {
			if pool, ok := a.Archive.(interface {
				TryPoolQueue(context.Context, temporalstate.PoolRequest) (bool, error)
			}); ok {
				w.RegisterActivityWithOptions(pool.TryPoolQueue, activity.RegisterOptions{Name: temporalstate.PoolActivity})
			}
			if verifier, ok := a.Archive.(interface {
				VerifyQueueRetirement(context.Context, temporalstate.RetirementLookup) (bool, error)
			}); ok {
				w.RegisterActivityWithOptions(verifier.VerifyQueueRetirement, activity.RegisterOptions{Name: temporalstate.RetirementCheckActivity})
			}
		}
	}
	if activities {
		w.RegisterActivityWithOptions(observeTaskResult(a, activityControl, a.Control), activity.RegisterOptions{Name: activityControl})
		w.RegisterActivityWithOptions(a.observeTask(activityExpire, a.Expire), activity.RegisterOptions{Name: activityExpire})
		w.RegisterActivityWithOptions(observeTaskResult(a, activitySnapshot, a.Snapshot), activity.RegisterOptions{Name: activitySnapshot})
		w.RegisterActivityWithOptions(a.observeMember(activityAdvance, a.Advance), activity.RegisterOptions{Name: activityAdvance})
		w.RegisterActivityWithOptions(a.observeMember(activityTools, a.Tools), activity.RegisterOptions{Name: activityTools})
		w.RegisterActivityWithOptions(a.observeTask(activityReply, a.Reply), activity.RegisterOptions{Name: activityReply})
		w.RegisterActivityWithOptions(a.observeTask(activityDeliver, a.Deliver), activity.RegisterOptions{Name: activityDeliver})
		w.RegisterActivityWithOptions(a.observeMember(activityCleanup, a.Cleanup), activity.RegisterOptions{Name: activityCleanup})
		w.RegisterActivityWithOptions(a.observeTask(activityFinalize, a.Finalize), activity.RegisterOptions{Name: activityFinalize})
		w.RegisterActivityWithOptions(a.observeTask(activityArchive, a.ArchiveFinal), activity.RegisterOptions{Name: activityArchive})
	}
}

// Control applies the durable inbox in sequence. Pause/cancel acknowledgements
// wait for observed cleanup; their permission guard is already effective at save.
func (a *Activities) Control(ctx context.Context, input TaskInput) (Control, error) {
	ctx = temporalstate.WithTask(ctx, input.Namespace, input.TaskID)
	r, err := a.Commands.Get(ctx, input.Namespace, input.TaskID)
	if err != nil {
		return Control{}, safeError(err)
	}
	if r.CleanupRequested {
		return a.controlInspectionCleanup(ctx, input, r)
	}
	if r.RetainsInspection() && terminalOutcome(r.State) {
		return Control{Cancelled: true, LastCommand: r.AppliedSequence}, nil
	}
	if r.DesiredState == durable.Expired {
		return Control{Cancelled: true, LastCommand: r.AppliedSequence}, nil
	}
	if r.DeadlineReached(time.Now()) && r.DesiredState != durable.Cancelled {
		if err := a.expireTask(ctx, input); err != nil {
			return Control{}, safeError(err)
		}
		r, err = a.Commands.Get(ctx, input.Namespace, input.TaskID)
		if err != nil {
			return Control{}, safeError(err)
		}
		// Stop applying queued commands at expiry. If the result was already
		// settled, the graph can finish cleanup and reject them at finalization.
		return Control{Cancelled: r.DesiredState == durable.Expired || r.DesiredState == durable.Cancelled, LastCommand: r.AppliedSequence}, nil
	}
	for _, command := range r.Commands {
		if command.State == durable.Applied || command.State == durable.Rejected {
			continue
		}
		r, err = a.Commands.Get(ctx, input.Namespace, input.TaskID)
		if err != nil {
			return Control{}, safeError(err)
		}
		if command.Input.Kind == "cancel" {
			if err := a.Graph.RequestStop(ctx, input.Namespace, input.TaskID); err != nil {
				return Control{}, safeError(err)
			}
		}
		if command.Input.Kind == "pause" || command.Input.Kind == "cancel" {
			g, err := a.Graph.Snapshot(ctx, input.Namespace, input.TaskID)
			if err != nil {
				return Control{}, safeError(err)
			}
			if !membersClosed(g) && (command.Input.Kind != "pause" || !membersQuiescent(g)) {
				if command.Input.Kind == "pause" && hasLaterResumeOrCancel(r.Commands, command.Sequence) {
					const reason = "pause_superseded"
					if err := a.Commands.RejectCommand(ctx, input.Namespace, input.TaskID, command.Receipt.ID, reason); err != nil {
						return Control{}, safeError(err)
					}
					a.logEvent(ctx, input, slog.LevelInfo, "command_rejected", append(telemetry.CommandAttrs(command.Receipt.ID, command.Input.Kind), slog.String("reason", reason))...)
					continue
				}
				if command.Input.Kind == "cancel" && hasUnknownCleanupIdentity(g) && r.State != "blocked" {
					if err := a.Commands.SetState(ctx, input.Namespace, input.TaskID, "blocked"); err != nil {
						return Control{}, safeError(err)
					}
					a.logEvent(ctx, input, slog.LevelInfo, "task_state_changed", slog.String("state", "blocked"),
						slog.String("reason", "cleanup_identity_unknown"))
				}
				break
			}
			state := durable.Paused
			if command.Input.Kind == "cancel" {
				state = durable.Cancelled
			}
			if err := a.Commands.SetState(ctx, input.Namespace, input.TaskID, state); err != nil {
				return Control{}, safeError(err)
			}
		}
		if command.Input.Kind == "answer" && r.DesiredState != durable.Cancelled {
			memberID := ""
			answered := false
			for _, question := range r.Questions {
				if question.ID == command.Input.QuestionID {
					memberID = question.MemberID
					answered = question.CommandID != ""
				}
			}
			if memberID == "" {
				return Control{}, safeError(task.ErrInvalid)
			}
			if !answered {
				if err := a.Graph.Answer(ctx, input.Namespace, input.TaskID, memberID, command.Input.QuestionID, command.Input.Text, command.Receipt.ID); err != nil {
					if errors.Is(err, task.ErrCapacity) {
						if err := a.Commands.RejectCommand(ctx, input.Namespace, input.TaskID, command.Receipt.ID, "message_capacity_exceeded"); err != nil {
							return Control{}, safeError(err)
						}
						attrs := telemetry.CommandAttrs(command.Receipt.ID, command.Input.Kind)
						a.logEvent(ctx, input, slog.LevelInfo, "command_rejected",
							append(attrs, slog.String("reason", "message_capacity_exceeded"))...)
						continue
					}
					if errors.Is(err, task.ErrConflict) || errors.Is(err, task.ErrUnavailable) {
						break
					}
					return Control{}, safeError(err)
				}
			}
		}
		if command.Input.Kind == "resume" {
			if err := a.Graph.ClearUnstartedSuspensions(ctx, input.Namespace, input.TaskID); err != nil {
				return Control{}, safeError(err)
			}
		}
		if err := a.Commands.ApplyCommand(ctx, input.Namespace, input.TaskID, command.Receipt.ID); err != nil {
			return Control{}, safeError(err)
		}
		a.logEvent(ctx, input, slog.LevelInfo, "command_applied", telemetry.CommandAttrs(command.Receipt.ID, command.Input.Kind)...)
	}
	r, err = a.Commands.Get(ctx, input.Namespace, input.TaskID)
	if err != nil {
		return Control{}, safeError(err)
	}
	if r.DesiredState == durable.Running && !r.DeadlineReached(time.Now()) {
		resumeErr := a.resume(ctx, input, r)
		if r.DeadlineReached(time.Now()) {
			// Re-observe expiry and completion before changing the lifecycle state.
			return Control{}, safeError(task.ErrConflict)
		}
		if resumeErr != nil && !errors.Is(resumeErr, task.ErrUnknown) {
			return Control{}, safeError(resumeErr)
		}
		state := durable.Running
		if resumeErr != nil {
			state = "blocked"
		}
		if err := a.Commands.SetState(ctx, input.Namespace, input.TaskID, state); err != nil {
			return Control{}, safeError(err)
		}
		if r.State != state {
			a.logEvent(ctx, input, slog.LevelInfo, "task_state_changed", slog.String("state", state))
		}
	}
	return Control{Paused: r.DesiredState == durable.Paused, Cancelled: r.DesiredState == durable.Cancelled, LastCommand: r.AppliedSequence}, nil
}

func hasLaterResumeOrCancel(commands []durable.Command, sequence int64) bool {
	for _, newer := range commands {
		if newer.Sequence > sequence && newer.State != durable.Rejected && (newer.Input.Kind == "resume" || newer.Input.Kind == "cancel") {
			return true
		}
	}
	return false
}

// controlInspectionCleanup starts from the durable command fence, before any
// terminal or deadline early return. The command settles only after readback.
func (a *Activities) controlInspectionCleanup(ctx context.Context, input TaskInput, d durable.Task) (Control, error) {
	control := Control{Cancelled: true, LastCommand: d.AppliedSequence}
	if d.DeadlineReached(time.Now()) && !terminalOutcome(d.State) {
		if err := a.expireTask(ctx, input); err != nil {
			return control, safeError(err)
		}
		current, err := a.Commands.Get(ctx, input.Namespace, input.TaskID)
		if err != nil {
			return control, safeError(err)
		}
		d = current
		control.LastCommand = d.AppliedSequence
	}
	if err := a.Graph.RequestStop(ctx, input.Namespace, input.TaskID); err != nil {
		return control, safeError(err)
	}
	g, err := a.Graph.Snapshot(ctx, input.Namespace, input.TaskID)
	if err != nil {
		return control, safeError(err)
	}
	if !membersClosed(g) {
		return control, nil
	}
	if completionReady(g) && !terminalOutcome(d.State) && d.DesiredState != durable.Cancelled {
		if err := a.Finalize(ctx, input); err != nil {
			return control, err
		}
	}
	if hasRetainedResources(g) {
		return control, nil
	}
	for _, command := range d.Commands {
		if command.Input.Kind == "cleanup" && command.State != durable.Applied && command.State != durable.Rejected {
			if err := a.Commands.ApplyCommand(ctx, input.Namespace, input.TaskID, command.Receipt.ID); err != nil {
				return control, safeError(err)
			}
			a.logEvent(ctx, input, slog.LevelInfo, "command_applied", telemetry.CommandAttrs(command.Receipt.ID, command.Input.Kind)...)
			control.LastCommand = command.Sequence
		}
	}
	return control, nil
}

func terminalOutcome(state string) bool {
	switch state {
	case durable.Expired, durable.Cancelled, "completed", "incomplete", "failed":
		return true
	default:
		return false
	}
}

func hasRetainedResources(r graph.Record) bool {
	for _, m := range r.Members {
		if m.ResourcesRetained {
			return true
		}
		for _, prior := range m.PriorExecutions {
			if prior.ResourcesRetained {
				return true
			}
		}
	}
	return false
}

// Snapshot returns only currently relevant member IDs, with no provider secrets.
func (a *Activities) Snapshot(ctx context.Context, input TaskInput) (Snapshot, error) {
	ctx = temporalstate.WithTask(ctx, input.Namespace, input.TaskID)
	r, err := a.Graph.Snapshot(ctx, input.Namespace, input.TaskID)
	if err != nil {
		return Snapshot{}, safeError(err)
	}
	d, err := a.Commands.Get(ctx, input.Namespace, input.TaskID)
	if err != nil {
		return Snapshot{}, safeError(err)
	}
	s := Snapshot{CommandRevision: d.Revision, Revision: r.Revision, Stopping: r.StopRequested, Completed: completionReady(r), Deadline: r.Deadline}
	s.Closed = membersClosed(r) && (d.State == durable.Cancelled || d.State == durable.Expired || r.State == "closed" || s.Completed)
	if d.RetainsInspection() {
		s.LogicalTerminal = terminalOutcome(d.State)
		s.KeepOpen = true
		if d.CleanupRequested {
			s.Stopping = true
			cleanupApplied := false
			for _, command := range d.Commands {
				if command.Input.Kind == "cleanup" && command.State == durable.Applied {
					cleanupApplied = true
					break
				}
			}
			s.Closed = membersClosed(r) && !hasRetainedResources(r) && s.LogicalTerminal && cleanupApplied
			s.KeepOpen = !s.Closed
		} else if terminalWorkspacePurge(d) {
			s.Closed = membersClosed(r) && !hasRetainedResources(r) && s.LogicalTerminal
			s.KeepOpen = !s.Closed
		}
	}

	s.Members, s.NextMember, s.MemberPageEnd = snapshotPage(r, d, input.NextMember, input.MemberPageEnd, input.InspectionCleanupSweep, s.Stopping || s.Completed)
	s.WaitForCommand = canWaitForCommand(r, d, s)
	s.WaitingForCleanupIdentity = (s.Stopping || s.Completed) && onlyUnknownCleanupIdentities(r, d)
	return s, nil

}

func unknownCleanupIdentity(m graph.Member) bool {
	return m.State == task.Held && m.StopRequested &&
		(m.Reason == "cleanup_session_identity_unknown" || m.Reason == "cleanup_work_identity_unknown")
}

func hasUnknownCleanupIdentity(r graph.Record) bool {
	return slices.ContainsFunc(r.Members, unknownCleanupIdentity)
}

func onlyUnknownCleanupIdentities(r graph.Record, d durable.Task) bool {
	if (d.CleanupRequested || terminalWorkspacePurge(d)) && hasRetainedResources(r) {
		return false
	}
	found := false
	for _, m := range r.Members {
		if m.State == task.Closed {
			continue
		}
		if !unknownCleanupIdentity(m) {
			return false
		}
		found = true
	}
	return found
}

func rejectedCreate(m graph.Member) bool {
	return m.State == task.Held && !m.StopRequested && !m.RecoveryRequested &&
		m.Reason == "session_create_rejected" && m.CreateFailure != nil &&
		m.CreateFailure.Valid() && m.CreateFailure.DefinitelyNotCreated
}

// An empty page can hide eligible members elsewhere in the graph. Only park
// when all attempts are closed or deliberately parked until a durable command.
func canWaitForCommand(g graph.Record, d durable.Task, s Snapshot) bool {
	if d.CleanupRequested {
		return false
	}
	for _, command := range d.Commands {
		if command.State != durable.Applied && command.State != durable.Rejected {
			return false
		}
	}
	if s.LogicalTerminal {
		return d.RetainsInspection() && s.KeepOpen && s.Closed
	}
	if s.Closed || s.Stopping || s.Completed || s.Deadline.IsZero() ||
		(d.DesiredState != durable.Running && d.DesiredState != durable.Paused) {
		return false
	}
	commandWait := d.DesiredState == durable.Paused
	for _, m := range g.Members {
		blocked := questionBlocks(d, m.ID)
		if d.DesiredState == durable.Running && !blocked && rejectedCreate(m) {
			commandWait = true
			continue
		}
		if m.State != task.Closed {
			if !m.UnstartedSuspended || m.Materialized || m.SessionID != "" || m.SandboxName != "" ||
				(d.DesiredState != durable.Paused && !blocked) {
				return false
			}
		} else if d.DesiredState == durable.Running && memberNeedsResume(d, m, blocked) {
			return false
		}
		commandWait = commandWait || blocked
	}
	return commandWait
}

// Each page bounds the Temporal payload and number of child events per round.
// The graph is append-only in member order, so the offset survives cleanup,
// replacement, and rollover. Paging does not check active session counts.
func snapshotPage(r graph.Record, d durable.Task, offset, end int, sweep int64, stopping bool) ([]MemberRef, int, int) {
	const pageSize = 32
	if offset <= 0 || offset >= end || end > len(r.Members) {
		offset, end = 0, len(r.Members)
	}
	page := make([]MemberRef, 0, pageSize)
	for i := offset; i < end; i++ {
		m := r.Members[i]
		if d.CleanupRequested || terminalWorkspacePurge(d) {
			ref, ok := inspectionMemberRef(m, sweep)
			if !ok {
				continue
			}
			page = append(page, ref)
			if len(page) == pageSize && i+1 < end {
				return page, i + 1, end
			}
			continue
		}
		if m.State == task.Closed {
			continue
		}
		blocked := questionBlocks(d, m.ID)
		if !stopping && d.DesiredState == durable.Running && !blocked && rejectedCreate(m) {
			continue
		}
		if !stopping && m.UnstartedSuspended && (d.DesiredState == durable.Paused || d.DesiredState == durable.Running && blocked) {
			continue
		}
		page = append(page, MemberRef{ID: m.ID, ExecutionID: m.ExecutionID, Cleanup: m.StopRequested || m.RecoveryRequested || blocked})
		if len(page) == pageSize && i+1 < end {
			return page, i + 1, end
		}
	}
	return page, 0, 0
}

// Alternate between the active attempt and retained predecessors so a
// held deletion cannot block cleanup of the other attempts of this member.
func inspectionMemberRef(m graph.Member, sweep int64) (MemberRef, bool) {
	var candidates []MemberRef
	if m.State != task.Closed || m.ResourcesRetained {
		candidates = append(candidates, MemberRef{ID: m.ID, ExecutionID: m.ExecutionID, Cleanup: true, Purge: true})
	}
	for _, prior := range m.PriorExecutions {
		if prior.ResourcesRetained {
			candidates = append(candidates, MemberRef{ID: m.ID, ExecutionID: prior.ID, Cleanup: true, Purge: true})
		}
	}
	if len(candidates) == 0 {
		return MemberRef{}, false
	}
	return candidates[max(0, sweep)%int64(len(candidates))], true
}

// Advance validates current publication authority before provider mutation.
func (a *Activities) Advance(ctx context.Context, input MemberInput) error {
	ctx = temporalstate.WithTask(ctx, input.Task.Namespace, input.Task.TaskID)
	if err := a.register(ctx, input); err != nil {
		return safeError(err)
	}
	return safeError(a.Graph.AdvanceMember(ctx, input.Task.Namespace, input.Task.TaskID, input.MemberID, input.ExecutionID))
}

// Tools processes native calls from the current authorized attempt.
func (a *Activities) Tools(ctx context.Context, input MemberInput) error {
	ctx = temporalstate.WithTask(ctx, input.Task.Namespace, input.Task.TaskID)
	if err := a.register(ctx, input); err != nil {
		return safeError(err)
	}
	return safeError(a.Graph.ProcessTools(ctx, input.Task.Namespace, input.Task.TaskID, input.MemberID, input.ExecutionID))
}

// Reply delivers already committed tool acknowledgements.
func (a *Activities) Reply(ctx context.Context, input TaskInput) error {
	ctx = temporalstate.WithTask(ctx, input.Namespace, input.TaskID)
	return safeError(a.Graph.Reply(ctx, input.Namespace, input.TaskID))
}

// Deliver reconciles peer and caller messages.
func (a *Activities) Deliver(ctx context.Context, input TaskInput) error {
	ctx = temporalstate.WithTask(ctx, input.Namespace, input.TaskID)
	return safeError(a.Graph.Deliver(ctx, input.Namespace, input.TaskID))
}

// Finalize records completion only after graph cleanup is verified.
func (a *Activities) Finalize(ctx context.Context, input TaskInput) error {
	ctx = temporalstate.WithTask(ctx, input.Namespace, input.TaskID)
	r, err := a.Commands.Get(ctx, input.Namespace, input.TaskID)
	if err != nil {
		return safeError(err)
	}
	if r.DesiredState == durable.Expired || r.RetainsInspection() && terminalOutcome(r.State) {
		// The logical outcome is already terminal. Only the graph cleanup state changes.
		return safeError(a.Graph.Finalize(ctx, input.Namespace, input.TaskID))
	}
	state := "completed"
	if r.DesiredState == durable.Cancelled {
		state = durable.Cancelled
	} else {
		g, err := a.Graph.Snapshot(ctx, input.Namespace, input.TaskID)
		if err != nil {
			return safeError(err)
		}
		for _, result := range g.Results {
			if result.ID == g.LatestResultID && result.Outcome != "success" {
				state = "incomplete"
				if result.Outcome == "failed" || result.Outcome == "failure" {
					state = "failed"
				}
			}
		}
	}
	if err := a.Graph.Finalize(ctx, input.Namespace, input.TaskID); err != nil {
		return safeError(err)
	}
	if err := a.Commands.SetState(ctx, input.Namespace, input.TaskID, state); err != nil {
		return safeError(err)
	}
	if r.State != state {
		a.logEvent(ctx, input, slog.LevelInfo, "task_finalized", slog.String("state", state))
	}
	return nil
}

func membersClosed(r graph.Record) bool {
	for _, member := range r.Members {
		if member.State != task.Closed {
			return false
		}
	}
	return true
}

// A parked, never-started attempt keeps its original generation. The graph
// establishes this marker under its mutation lock before suspension is acknowledged.
func membersQuiescent(r graph.Record) bool {
	for _, m := range r.Members {
		if m.State != task.Closed && !m.UnstartedSuspended {
			return false
		}
	}
	return true
}

// Never record raw provider, storage or transport errors in Temporal history.
func safeError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	if errors.Is(err, task.ErrInvalid) || errors.Is(err, task.ErrNotFound) {
		return temporal.NewNonRetryableApplicationError("task operation rejected", "invalid", nil)
	}
	if errors.Is(err, task.ErrUnknown) {
		return temporal.NewNonRetryableApplicationError("external outcome unresolved", "unresolved", nil)
	}
	return temporal.NewApplicationError("task dependency unavailable", "unavailable")
}

func (a *Activities) register(ctx context.Context, input MemberInput) error {
	ctx = temporalstate.WithTask(ctx, input.Task.Namespace, input.Task.TaskID)
	d, err := a.Commands.Get(ctx, input.Task.Namespace, input.Task.TaskID)
	if err != nil {
		return err
	}
	if !d.AllowsNewWork(time.Now()) || questionBlocks(d, input.MemberID) {
		return task.ErrConflict
	}
	g, err := a.Graph.Snapshot(ctx, input.Task.Namespace, input.Task.TaskID)
	if err != nil {
		return err
	}
	for _, m := range g.Members {
		if m.ID != input.MemberID {
			continue
		}
		if m.ExecutionID != input.ExecutionID {
			return task.ErrConflict
		}
		if err := a.Commands.RegisterWork(ctx, g.Namespace, g.ID, m.ID, m.Role, m.ExecutionID, m.Attempt); err != nil {
			return err
		}
		if a.Logger != nil {
			registered := false
			for _, work := range d.WorkItems {
				if work.ID == m.ID && work.ActiveAttempt == m.Attempt {
					registered = true
					break
				}
			}
			if !registered {
				a.logEvent(ctx, input.Task, slog.LevelInfo, "assignment_registered",
					telemetry.AssignmentAttrs(m.ID, m.ExecutionID)...)
			}
		}
		return a.Commands.AttemptAllowed(ctx, g.Namespace, g.ID, m.ID, m.Attempt)
	}
	return task.ErrNotFound
}

func questionBlocks(d durable.Task, memberID string) bool {
	for _, q := range d.Questions {
		if q.CommandID != "" {
			continue
		}
		if len(q.WorkItemIDs) == 0 {
			return true
		}
		for _, id := range q.WorkItemIDs {
			if id == memberID {
				return true
			}
		}
	}
	return false
}

func (a *Activities) resume(ctx context.Context, input TaskInput, d durable.Task) error {
	g, err := a.Graph.Snapshot(ctx, input.Namespace, input.TaskID)
	if err != nil {
		return err
	}
	if completionReady(g) || g.StopRequested {
		return nil
	}
	blocked := false
	for _, m := range g.Members {
		if m.State != task.Closed || !memberNeedsResume(d, m, questionBlocks(d, m.ID)) {
			continue
		}
		continuation := continuationRefs(d, g, m)
		if err := a.Commands.RevokeWork(ctx, input.Namespace, input.TaskID, m.ID, m.Attempt); err != nil && !errors.Is(err, task.ErrNotFound) {
			return err
		}
		if err := a.Graph.ReplaceMember(ctx, input.Namespace, input.TaskID, m.ID, m.ExecutionID, string(continuation)); err != nil {
			if errors.Is(err, task.ErrUnknown) {
				blocked = true
				continue
			}
			if errors.Is(err, task.ErrCapacity) {
				blocked = true
				if holder, ok := a.Graph.(recoveryHolder); ok {
					// A read-projection failure must not prevent independent
					// members or the task deadline from progressing. Retry the
					// same fenced annotation on the next observation.
					if err := holder.HoldRecovery(ctx, input.Namespace, input.TaskID, m.ID, m.ExecutionID); err != nil && ctx.Err() != nil {
						return ctx.Err()
					}
				}
				continue
			}
			return err
		}
		a.logEvent(ctx, input, slog.LevelInfo, "assignment_replaced",
			telemetry.AssignmentAttrs(m.ID, m.ExecutionID)...)
	}
	if blocked {
		return task.ErrUnknown
	}
	return nil
}

func memberNeedsResume(d durable.Task, m graph.Member, blocked bool) bool {
	return m.StopRequested && (m.RecoveryRequested || m.WaitingForAnswer && !blocked ||
		(d.DesiredState == durable.Running && !blocked && (m.Reason == task.PauseWorkspaceRetainedReason || m.Reason == task.PauseWorkspaceClosedReason)) ||
		(d.State == durable.Paused || d.State == "blocked") && !blocked && (m.Role == "coordinator" || m.ResultID == ""))
}

type recoveryHolder interface {
	HoldRecovery(context.Context, string, string, string, string) error
}

func completionReady(r graph.Record) bool {
	if !r.HasCurrentFinalResult() {
		return false
	}
	for _, action := range r.Actions {
		if !action.ReplyConfirmed && !action.Retired {
			return false
		}
	}
	for _, delivery := range r.Deliveries {
		if delivery.SupersededBy == "" && !graph.DeliveryReceived(r, delivery) {
			return false
		}
	}
	return true
}

// Expire applies the lifecycle contract stored with the task.
func (a *Activities) Expire(ctx context.Context, input TaskInput) error {
	ctx = temporalstate.WithTask(ctx, input.Namespace, input.TaskID)

	return safeError(a.expireTask(ctx, input))
}

func (a *Activities) expireTask(ctx context.Context, input TaskInput) error {
	ctx = temporalstate.WithTask(ctx, input.Namespace, input.TaskID)
	d, err := a.Commands.Get(ctx, input.Namespace, input.TaskID)
	if err != nil {
		return err
	}
	if d.DesiredState == durable.Cancelled || d.DesiredState == durable.Expired {
		return nil
	}
	g, err := a.Graph.Snapshot(ctx, input.Namespace, input.TaskID)
	if err != nil {
		return err
	}
	if g.Reason != "deadline_reached" && (g.StopRequested || completionReady(g) || g.State == "closed") {
		return nil
	}
	if err := a.Graph.RequestExpiry(ctx, input.Namespace, input.TaskID); err != nil {
		return err
	}
	if err := a.Commands.SystemExpire(ctx, input.Namespace, input.TaskID); err != nil {
		return err
	}
	a.logEvent(ctx, input, slog.LevelInfo, "task_expired")
	return nil
}

func continuationRefs(d durable.Task, g graph.Record, member graph.Member) []byte {
	refs := struct {
		Plans       []string `json:"plan_ids"`
		Questions   []string `json:"question_ids"`
		Results     []string `json:"result_ids"`
		Instruction string   `json:"instruction"`
	}{Instruction: "Reconstruct context from saved evidence using workflow_evidence and workflow_read_result. Earlier records and objections remain authoritative."}
	if len(member.Workflow.Repositories) > 0 {
		refs.Instruction += " New checkouts start from your pushed branch when available, or the pinned starting commit. Use saved result refs to revisit a teammate’s exact commits."
	}
	if member.Reason == task.PauseWorkspaceRetainedReason {
		refs.Instruction += " The previous sandbox was retained with changes whose remote recovery could not be verified. Its identity is recorded on the prior execution."
	}
	for i := max(0, len(d.Plans)-5); i < len(d.Plans); i++ {
		refs.Plans = append(refs.Plans, d.Plans[i].ID)
	}
	for _, q := range d.Questions {
		if q.CommandID == "" && len(refs.Questions) < 20 {
			refs.Questions = append(refs.Questions, q.ID)
		}
	}
	for i := max(0, len(g.Results)-20); i < len(g.Results); i++ {
		refs.Results = append(refs.Results, g.Results[i].ID)
	}
	raw, _ := json.Marshal(refs)
	return raw
}

// ArchiveFinal persists final evidence through the configured immutable artifact archive.
func (a *Activities) ArchiveFinal(ctx context.Context, input TaskInput) error {
	if a.Archive == nil {
		return nil
	}
	if err := a.Archive.ArchiveTask(ctx, input.Namespace, input.TaskID); err != nil {
		return safeError(err)
	}
	a.logEvent(ctx, input, slog.LevelInfo, "task_archived")
	return nil
}
