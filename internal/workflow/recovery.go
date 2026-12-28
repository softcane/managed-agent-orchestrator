package workflow

import (
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

// Checkpoint contains only portable evidence. IDs refer to immutable accepted
// results under the original task. No provider transcript or credentials move.
type Checkpoint struct {
	FromExecution string    `json:"from_execution"`
	Destination   string    `json:"destination"`
	Assignment    string    `json:"assignment"`
	Deadline      time.Time `json:"deadline"`
	ResultIDs     []string  `json:"result_ids,omitempty"`
	Remaining     string    `json:"remaining"`
	Unresolved    []string  `json:"unresolved"`
}

func (s *Service) freezeFallback(primary task.Binding, f *task.Fallback, resolve func(string) (task.Binding, error)) (*task.Fallback, error) {
	if f == nil {
		return nil, nil
	}
	if f.ProfileName == "" || f.ProfileName == primary.ProfileName || f.MaxAttempts < 2 || f.MaxAttempts > 8 || f.Allow == nil {
		return nil, task.ErrInvalid
	}
	if f.ResultNames != nil && (len(f.ResultNames) == 0 || len(f.ResultNames) > 8 || !slices.Contains(f.Allow, "Results")) {
		return nil, task.ErrInvalid
	}
	for i, grant := range f.Allow {
		if !slices.Contains([]string{"Input", "Results", "Messages", "Workspace"}, grant) || slices.Contains(f.Allow[:i], grant) {
			return nil, task.ErrInvalid
		}
	}
	b, err := resolve(f.ProfileName)
	if err != nil {
		return nil, err
	}
	if b.Provider == primary.Provider || b.ProfileName != f.ProfileName {
		return nil, task.ErrInvalid
	}
	cp, ok := s.runtime.(task.CapabilityProvider)
	if !ok {
		return nil, task.ErrInvalid
	}
	for _, binding := range []task.Binding{primary, b} {
		caps := cp.Capabilities(binding)
		if !caps.Recovery || !caps.Cancellation {
			return nil, task.ErrInvalid
		}
	}
	return &task.Fallback{ProfileName: f.ProfileName, Binding: b, MaxAttempts: f.MaxAttempts, Allow: slices.Clone(f.Allow), ResultNames: slices.Clone(f.ResultNames)}, nil
}

// Allows applies to every attempt at the fallback destination, even after pause.
func (m Member) Allows(class string) bool {
	return m.Checkpoint == nil || m.Workflow.Fallback != nil && slices.Contains(m.Workflow.Fallback.Allow, class)
}

// VisibleResults removes the free-form delegation key even when referencing
// an allowed output. The original task graph remains unchanged.
func (m Member) VisibleResults(refs []ResultRef) []ResultRef {
	if !m.Allows("Results") {
		return nil
	}
	if m.Checkpoint == nil {
		return refs
	}
	visible := slices.Clone(refs)
	for i := range visible {
		visible[i].WorkKey = ""
	}
	return visible
}

func (m Member) restrictedResults() bool {
	return m.Checkpoint != nil && m.Workflow.Fallback != nil && len(m.Workflow.Fallback.ResultNames) > 0
}

func (m Member) permitsDelivery(d Delivery) bool {
	id := d.ID
	if d.OriginDeliveryID != "" {
		id = d.OriginDeliveryID
	}
	if strings.HasPrefix(id, "handoff-") {
		return m.Allows("Results")
	}
	return m.Allows("Messages")
}

// RecoveryBlock is evaluated on the saved graph before a destination can be
// selected. The caller separately verifies the authoritative child and deadline.
func RecoveryBlock(r Record, m Member) string {
	if r.StopRequested || !m.StopRequested || m.State != task.Closed || m.ResourcesRetained {
		return "recovery_shutdown_unverified"
	}
	f := m.Workflow.Fallback
	if f == nil {
		return "fallback_disabled"
	}
	if m.Attempt >= f.MaxAttempts {
		return "execution_attempts_exhausted"
	}
	if f.ProfileName == "" || f.Binding.ProfileName != f.ProfileName || f.Binding.Provider == "" {
		return "fallback_disabled"
	}
	if len(r.Repositories) > 0 && !slices.Contains(f.Allow, "Workspace") || len(m.Workflow.Repositories) > 0 && !task.UsesSandbox(f.Binding) ||
		len(m.Dependencies) > 0 && !slices.Contains(f.Allow, "Results") {
		return "recovery_data_denied"
	}
	for _, a := range r.Actions {
		if (a.ExecutionID == m.ExecutionID || a.MemberID == m.ID) && !a.ReplyConfirmed && (a.Held || a.ReplyAttempted && (a.ReplyDispatches == 0 || a.ReplyDispatches != a.ReplyNotDispatched)) {
			return "recovery_effect_unresolved"
		}
	}
	m.Checkpoint = &Checkpoint{}
	for _, d := range r.Deliveries {
		if d.RecipientID != m.ID && d.SenderID != m.ID {
			continue
		}
		received := DeliveryReceived(r, d)
		if !received && (d.Held || d.Attempted && (d.Dispatches == 0 || d.Dispatches != d.NotDispatched)) {
			return "recovery_effect_unresolved"
		}
		if d.SupersededBy == "" && d.RecipientID == m.ID && (!received || d.RequiresResponse && !d.Responded) && !m.permitsDelivery(d) {
			return "recovery_data_denied"
		}
	}
	return ""
}

// ShutdownBlock checks the execution itself, independently of its graph
// projection. Both the activity and Temporal's atomic write path enforce it.
func ShutdownBlock(r Record, m Member, child task.Record) string {
	if !m.Materialized || m.SessionID == "" || child.State != task.Closed || !child.StopRequested ||
		m.Checkpoint == nil && !child.RuntimeTerminal || child.RuntimeEnvironmentID != m.RuntimeEnvironmentID ||
		child.ID != m.ExecutionID || child.ParentID != r.ID || child.Namespace != r.Namespace ||
		child.WorkItemID != m.ID || child.Attempt != m.Attempt || child.SessionID != m.SessionID ||
		child.ResourcesRetained || !claimReplacementSafe(child) ||
		m.RecoveryCause == "sandbox_container_terminated" && !ephemeralWorkerStopped(child) ||
		child.Workflow.Binding.Mode == task.CustomerManaged && child.ComputeAttempted &&
			(child.Worker.State != "stopped" || !task.ValidWorkerTransition(task.WorkerReceipt{}, child.Worker)) {
		return "recovery_shutdown_unverified"
	}
	for _, calls := range child.PodToolRecovery {
		for _, call := range calls {
			if !call.Confirmed {
				return "recovery_effect_unresolved"
			}
		}
	}
	return ""
}

// Only a terminal ephemeral worker is eligible. A failed Pod on a verified
// persistent volume follows the separate same-session repair protocol.
func ephemeralWorkerStopped(child task.Record) bool {
	return task.UsesSandbox(child.Workflow.Binding) && child.SandboxUID != "" &&
		child.WorkspacePod != nil && child.WorkspacePod.UID != "" && child.WorkspacePod.WorkspaceUID == ""
}

// PortableRecovery excludes local queue repair, workspace restoration and
// requested suspension. A resumed fallback stays on its approved destination.
func (m Member) PortableRecovery() bool {
	return m.Checkpoint != nil || m.RecoveryRequested && (m.RecoveryCause == "provider_session_terminal" || m.RecoveryCause == "worker_stopped" ||
		m.RecoveryCause == "sandbox_container_terminated" && m.Workflow.Fallback != nil)
}

// PortableReplacement derives the only allowed cross-provider projection.
// The Temporal validator recomputes it from the previous immutable graph.
func PortableReplacement(r Record, m Member) Member {
	f := m.Workflow.Fallback
	cp := &Checkpoint{FromExecution: m.ExecutionID, Destination: f.ProfileName, Assignment: m.ID, Deadline: r.Deadline, Remaining: "Complete the unfinished assignment. Reuse accepted outputs via workflow_read_result. Do not repeat completed actions.", Unresolved: []string{}}
	m.Checkpoint = cp
	if m.Allows("Results") {
		for _, ref := range r.Results[max(0, len(r.Results)-20):] {
			cp.ResultIDs = append(cp.ResultIDs, ref.ID)
		}
	}
	if !m.Allows("Input") || m.Role != "coordinator" && (!m.Allows("Messages") || !m.Allows("Results") && len(m.Dependencies) > 0) {
		m.Text = "Continue the " + m.Role + " assignment using the approved checkpoint."
		if m.Role == "coordinator" {
			m.Text = coordinatorText(m.Workflow, m.Text)
		}
	}
	m.Workflow.Binding = f.Binding
	m.Continuation = encode(cp)
	return m
}

var errDataDenied = errors.New("data unavailable to this attempt")

func (m Member) resultView(result Result) (string, *Result, error) {
	if !m.Allows("Results") {
		return "", nil, errDataDenied
	}
	if !m.restrictedResults() {
		if m.Checkpoint != nil {
			result.WorkKey = ""
			if !m.Allows("Messages") {
				result.RespondingTo = nil
			}
		}
		return encode(result), nil, nil
	}
	// Free-form reports, limitations and Git metadata can describe other outputs.
	filtered := Result{ID: result.ID, MemberID: result.MemberID, Role: result.Role, Outcome: result.Outcome}
	for _, o := range result.Outputs {
		if slices.Contains(m.Workflow.Fallback.ResultNames, o.Name) {
			filtered.Outputs = append(filtered.Outputs, Output{Name: o.Name, Kind: o.Kind, Content: o.Content, SHA256: o.SHA256})
		}
	}
	if len(filtered.Outputs) == 0 {
		return "", nil, errDataDenied
	}
	return encode(filtered), nil, nil
}

// AllowsRepositoryEvidence covers saved commits, including indirect lookups
// during review and final delivery. A named output grant excludes Git metadata.
func (m Member) AllowsRepositoryEvidence() bool {
	return m.Allows("Workspace") && m.Allows("Results") && !m.restrictedResults()
}

// AllowsEvidence also covers records that can combine several input classes.
func (m Member) AllowsEvidence(kind string) bool {
	if m.Checkpoint == nil {
		return true
	}
	if kind == "results" {
		return m.Allows("Results")
	}
	return m.Allows("Messages") && m.Allows("Input") && m.Allows("Results") && !m.restrictedResults()
}

func (m Member) permitsTool(call task.ToolCall) bool {
	if m.Checkpoint == nil {
		return true
	}
	switch call.Name {
	case "workflow_read_result":
		return m.Allows("Results")
	case "workflow_message", "workflow_question":
		return m.Allows("Messages")
	case "workflow_review":
		return m.AllowsRepositoryEvidence()
	case "workflow_evidence":
		var input struct {
			Kind   string `json:"kind"`
			Offset int    `json:"offset"`
			Limit  int    `json:"limit"`
		}
		return decode(call.Arguments, &input) == nil && m.AllowsEvidence(input.Kind)
	case "workflow_delegate":
		// A new delegate could read other outputs on the replacement's behalf.
		return m.Allows("Input") && m.Allows("Messages") && m.Allows("Results") && !m.restrictedResults()
	case "workflow_status", "workflow_read_message", "workflow_plan", "workflow_release", "workflow_result":
		return true
	default:
		return false
	}
}
