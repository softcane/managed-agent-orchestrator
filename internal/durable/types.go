// Package durable owns task intent, command receipts and attempt guards.
// Temporal owns scheduling; these records never independently choose work.
package durable

import (
	"context"
	"time"
)

// Durable backend, desired states, and command delivery states.
const (
	Backend   = "temporal"
	Running   = "running"
	Paused    = "paused"
	Cancelled = "cancelled"
	Expired   = "expired"
	Saved     = "saved"
	Delivered = "delivered"
	Applied   = "applied"
	Rejected  = "rejected"
)

// Receipt is immutable and returned unchanged on an exact request retry.
type Receipt struct {
	ID        string    `json:"id"`
	TaskID    string    `json:"task_id"`
	Namespace string    `json:"namespace"`
	RequestID string    `json:"request_id"`
	Kind      string    `json:"kind"`
	Actor     string    `json:"actor"`
	State     string    `json:"state"`
	CreatedAt time.Time `json:"created_at"`
}

// CommandInput is a validated task command; answers cannot resolve actions.
type CommandInput struct {
	Kind       string `json:"kind"`
	QuestionID string `json:"question_id,omitempty"`
	Text       string `json:"text,omitempty"`
}

// Command separates original acceptance from delivery and application.
type Command struct {
	Receipt     Receipt      `json:"receipt"`
	Input       CommandInput `json:"input"`
	Digest      string       `json:"digest"`
	Sequence    int64        `json:"sequence"`
	State       string       `json:"state"`
	DeliveredAt *time.Time   `json:"delivered_at,omitempty"`
	AppliedAt   *time.Time   `json:"applied_at,omitempty"`
	Reason      string       `json:"reason,omitempty"`
}

// Question persists a correlated human wait and the work it blocks.
type Question struct {
	ID          string    `json:"id"`
	MemberID    string    `json:"member_id"`
	Attempt     int64     `json:"attempt"`
	Text        string    `json:"text"`
	WorkItemIDs []string  `json:"work_item_ids,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
	Answer      string    `json:"answer,omitempty"`
	AnsweredBy  string    `json:"answered_by,omitempty"`
	CommandID   string    `json:"command_id,omitempty"`
}

// Plan is an immutable coordinator-authored revision, retaining failed approaches.
type Plan struct {
	ID          string    `json:"id"`
	Revision    int64     `json:"revision"`
	MemberID    string    `json:"member_id"`
	Attempt     int64     `json:"attempt"`
	Text        string    `json:"text"`
	WorkItemIDs []string  `json:"work_item_ids,omitempty"`
	Objections  []string  `json:"objections,omitempty"`
	Abandoned   []string  `json:"abandoned,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
}

// Attempt is a single execution's publication capability for a logical work item.
type Attempt struct {
	Generation  int64     `json:"generation"`
	ExecutionID string    `json:"execution_id"`
	Revoked     bool      `json:"revoked"`
	CreatedAt   time.Time `json:"created_at"`
}

// WorkItem survives execution replacement and retains its attempt identities.
type WorkItem struct {
	ID            string    `json:"id"`
	Role          string    `json:"role"`
	ActiveAttempt int64     `json:"active_attempt"`
	Attempts      []Attempt `json:"attempts"`
}

// Audit records validated intent and application without provider secrets.
type Audit struct {
	ID    string    `json:"id"`
	Actor string    `json:"actor"`
	Kind  string    `json:"kind"`
	At    time.Time `json:"at"`
}

// Review records an independent decision about one exact saved candidate.
type Review struct {
	ID               string    `json:"id"`
	MemberID         string    `json:"member_id"`
	Attempt          int64     `json:"attempt"`
	ResultID         string    `json:"result_id"`
	RequestDigest    string    `json:"request_digest,omitempty"`
	TestReport       string    `json:"test_report,omitempty"`
	TestReportSource string    `json:"test_report_source,omitempty"`
	AuthorMemberID   string    `json:"author_member_id"`
	Approved         bool      `json:"approved"`
	Findings         []string  `json:"findings,omitempty"`
	CreatedAt        time.Time `json:"created_at"`
}

// Restoration records trusted workspace readback before a connector is released.
type Restoration struct {
	ID          string    `json:"id"`
	MemberID    string    `json:"member_id"`
	Attempt     int64     `json:"attempt"`
	WorkspaceID string    `json:"workspace_id"`
	StorageID   string    `json:"storage_id,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
}

// Task extends the existing workflow graph with lifetime and command authority.
type Task struct {
	WorkspaceRetention  bool          `json:"workspace_retention,omitempty"`
	InspectionRetention bool          `json:"inspection_retention,omitempty"`
	CleanupRequested    bool          `json:"cleanup_requested,omitempty"`
	ContractVersion     string        `json:"contract_version,omitempty"`
	Deadline            time.Time     `json:"deadline,omitzero"`
	ID                  string        `json:"id"`
	Namespace           string        `json:"namespace"`
	Backend             string        `json:"backend"`
	Revision            int64         `json:"revision"`
	DesiredState        string        `json:"desired_state"`
	State               string        `json:"state"`
	Started             bool          `json:"started"`
	CreatedAt           time.Time     `json:"created_at"`
	UpdatedAt           time.Time     `json:"updated_at"`
	AppliedSequence     int64         `json:"applied_sequence"`
	Commands            []Command     `json:"commands"`
	Questions           []Question    `json:"questions"`
	Plans               []Plan        `json:"plans"`
	WorkItems           []WorkItem    `json:"work_items"`
	Restorations        []Restoration `json:"restorations"`
	Reviews             []Review      `json:"reviews"`
	Audit               []Audit       `json:"audit"`
}

// Store commits task changes with a revision compare-and-swap and evidence guards.
type Store interface {
	Get(context.Context, string, string) (Task, error)
	Save(context.Context, Task, int64) (Task, error)
}

// DeadlineReached reports when the accepted task lifetime has ended.
func (t Task) DeadlineReached(now time.Time) bool {
	return !now.Before(t.Deadline)
}

// AllowsNewWork reports current authority to admit new work or evidence.
func (t Task) AllowsNewWork(now time.Time) bool {
	return !t.CleanupRequested && t.DesiredState == Running && !terminalState(t.State) && !t.DeadlineReached(now)
}

// RetainsInspection reports whether a task keeps resources for explicit cleanup.
func (t Task) RetainsInspection() bool { return t.InspectionRetention || t.WorkspaceRetention }
