package workflow

import (
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

// Engine coordinates a durable parent graph and independent assignment sessions.
type Engine struct {
	store      Store
	executions task.Store
	runtime    task.TeamRuntime
	executor   *task.Engine
	Now        func() time.Time
	Tools      DomainTools
	Authority  AttemptAuthority
	Logger     *slog.Logger
}

// NewEngine connects the graph operations invoked by Temporal activities.
func NewEngine(store Store, executions task.Store, runtime task.TeamRuntime, compute task.Compute) (*Engine, error) {
	if store == nil || executions == nil || runtime == nil {
		return nil, task.ErrInvalid
	}
	executor, err := task.NewEngine(executions, runtime, compute)
	if err != nil {
		return nil, err
	}
	return &Engine{store: store, executions: executions, runtime: runtime, executor: executor, Now: time.Now}, nil
}

func (e *Engine) save(ctx context.Context, r *Record) error {
	r.UpdatedAt = e.Now().UTC()
	saved, err := e.store.Save(ctx, *r, r.Revision)
	if err == nil {
		*r = saved
	}
	return err
}

func (e *Engine) commit(ctx context.Context, r *Record, results ...Result) error {
	r.UpdatedAt = e.Now().UTC()
	saved, err := e.store.Commit(ctx, *r, r.Revision, results)
	if err == nil {
		*r = saved
	}
	return err
}

func syncMember(m *Member, child task.Record) {
	previousReason := m.Reason
	if m.RecoveryCause == "" && child.RuntimeTerminal && (child.Reason == "provider_session_terminal" || child.Reason == "worker_stopped" ||
		child.Reason == "sandbox_container_terminated" && ephemeralWorkerStopped(child)) {
		m.RecoveryCause = child.Reason
	}
	syncClaimEvidence(m, child)
	if child.CreateFailure != nil && child.CreateFailure.Valid() {
		failure := *child.CreateFailure
		m.CreateFailure = &failure
	}
	m.State = child.State
	m.ResourcesRetained = child.ResourcesRetained
	m.SessionID = child.SessionID
	m.RuntimeEnvironmentID = child.RuntimeEnvironmentID
	m.SandboxName = child.SandboxName
	m.Reason = child.Reason
	m.StopRequested = child.StopRequested
	if m.ProtocolHeld && child.State != task.Closed {
		m.State = task.Held
		m.Reason = previousReason
	}
}

// syncClaimEvidence updates only safe poll metadata, leaving lifecycle and stop
// intent untouched. Cleanup persists this evidence before native teardown.
func syncClaimEvidence(m *Member, child task.Record) bool {
	previousCause, previousObservation, previousHistory := m.RecoveryCause, m.ClaimObservation, m.ClaimPollHistory
	previousLength := len(m.ClaimPollHistory)
	if len(child.ClaimPollHistory) >= previousLength && slices.Equal(m.ClaimPollHistory, child.ClaimPollHistory[:previousLength]) {
		retired := false
		if m.ClaimObservation != nil {
			for _, receipt := range child.ClaimPollHistory[previousLength:] {
				if receipt.Retires(*m.ClaimObservation) {
					retired = true
					break
				}
			}
		}
		if child.ClaimObservation == nil {
			if retired {
				m.ClaimObservation = nil
			}
		} else if m.ClaimObservation == nil || *m.ClaimObservation == *child.ClaimObservation || retired {
			observation := *child.ClaimObservation
			m.ClaimObservation = &observation
		}
		m.ClaimPollHistory = slices.Clone(child.ClaimPollHistory)
	}
	if m.RecoveryCause == "" && child.State == task.Held && (child.Reason == "work_claim_outcome_unknown" || child.Reason == "work_secret_unavailable") {
		m.RecoveryCause = child.Reason
	}
	observationEqual := previousObservation == nil && m.ClaimObservation == nil || previousObservation != nil && m.ClaimObservation != nil && *previousObservation == *m.ClaimObservation
	return previousCause != m.RecoveryCause || !observationEqual || !slices.Equal(previousHistory, m.ClaimPollHistory)
}

func resultReplied(r Record, id string) bool {
	m, exists := member(r, id)
	if !exists || m.ResultID == "" {
		return false
	}
	for _, a := range r.Actions {
		if a.MemberID == id && a.Reply.Call.Name == "workflow_result" && !a.Reply.IsError && a.ReplyConfirmed {
			var receipt struct {
				ResultID string `json:"result_id"`
			}
			if json.Unmarshal([]byte(a.Reply.Content), &receipt) == nil && receipt.ResultID == m.ResultID {
				return true
			}
		}
	}
	return false
}

func requestFor(r Record, m Member) task.CreateRequest {
	m.Workflow.Binding = m.Workflow.Binding.ForRuntime(m.RuntimeEnvironmentID)
	return task.CreateRequest{TaskID: m.ExecutionID, ParentTaskID: r.ID, Namespace: r.Namespace, Workflow: m.Workflow, Text: memberText(m)}
}

func resultRef(r Result) ResultRef {
	return ResultRef{ID: r.ID, MemberID: r.MemberID, Role: r.Role, WorkKey: r.WorkKey, Outcome: r.Outcome}
}

func enqueueResult(r *Record, result Result) {
	if len(r.Members) == 0 {
		return
	}
	id := "handoff-" + hash([]string{r.ID, result.ID})[:32]
	if !r.Members[0].Allows("Results") {
		return
	}
	text := "Assignment " + result.MemberID + " (" + result.Role + ") saved result " + result.ID +
		" with outcome " + result.Outcome + ". Read the original outputs with workflow_read_result before using them."
	r.Deliveries = append(r.Deliveries, Delivery{
		ID: id, SenderID: result.MemberID, RecipientID: r.Members[0].ID,
		Message: task.Message{ID: id, Text: applicationMessageText(id, text, false)},
	})
}

// SetExternalWorker wires the trusted customer executor before workers start.
func (e *Engine) SetExternalWorker(worker task.ExternalWorker) { e.executor.SetExternalWorker(worker) }
