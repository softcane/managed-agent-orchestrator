// Package workflow coordinates durable teams across provider-managed sessions.
package workflow

import (
	"context"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

// Member is an accepted assignment, including its independently frozen Profile.
type Member struct {
	Checkpoint           *Checkpoint                `json:"checkpoint,omitempty"`
	ResourcesRetained    bool                       `json:"resources_retained,omitempty"`
	UnstartedSuspended   bool                       `json:"unstarted_suspended,omitempty"`
	WaitingForAnswer     bool                       `json:"waiting_for_answer,omitempty"`
	RecoveryRequested    bool                       `json:"recovery_requested,omitempty"`
	RecoveryCause        string                     `json:"recovery_cause,omitempty"`
	CreateFailure        *task.SessionCreateFailure `json:"create_failure,omitempty"`
	ClaimObservation     *task.PollObservation      `json:"claim_observation,omitempty"`
	ClaimPollHistory     []task.PollObservation     `json:"claim_poll_history,omitempty"`
	ExecutionID          string                     `json:"execution_id,omitempty"`
	Attempt              int64                      `json:"attempt,omitempty"`
	Continuation         string                     `json:"continuation,omitempty"`
	PriorExecutions      []ExecutionRef             `json:"prior_executions,omitempty"`
	ProtocolHeld         bool                       `json:"protocol_held,omitempty"`
	ID                   string                     `json:"id"`
	ParentMemberID       string                     `json:"parent_member_id,omitempty"`
	Role                 string                     `json:"role"`
	WorkKey              string                     `json:"work_key,omitempty"`
	Text                 string                     `json:"text"`
	Workflow             task.Workflow              `json:"workflow"`
	Dependencies         []string                   `json:"dependencies,omitempty"`
	Depth                int                        `json:"depth"`
	CreatedAt            time.Time                  `json:"created_at"`
	Materialized         bool                       `json:"materialized"`
	ResultID             string                     `json:"result_id,omitempty"`
	Outcome              string                     `json:"outcome,omitempty"`
	State                task.State                 `json:"state"`
	SessionID            string                     `json:"session_id,omitempty"`
	RuntimeEnvironmentID string                     `json:"runtime_environment_id,omitempty"`
	SandboxName          string                     `json:"sandbox_name,omitempty"`
	Reason               string                     `json:"reason,omitempty"`
	StopRequested        bool                       `json:"stop_requested"`
	AwaitingResponse     bool                       `json:"awaiting_response"`
}

// ExecutionRef retains identities after a logical member receives a replacement.
type ExecutionRef struct {
	Provider             string                     `json:"provider,omitempty"`
	ProfileName          string                     `json:"profile_name,omitempty"`
	RuntimeEnvironmentID string                     `json:"runtime_environment_id,omitempty"`
	Checkpoint           *Checkpoint                `json:"checkpoint,omitempty"`
	ResourcesRetained    bool                       `json:"resources_retained,omitempty"`
	ID                   string                     `json:"id"`
	Attempt              int64                      `json:"attempt"`
	SessionID            string                     `json:"session_id,omitempty"`
	SandboxName          string                     `json:"sandbox_name,omitempty"`
	RecoveryCause        string                     `json:"recovery_cause,omitempty"`
	CreateFailure        *task.SessionCreateFailure `json:"create_failure,omitempty"`
	ClaimObservation     *task.PollObservation      `json:"claim_observation,omitempty"`
	ClaimPollHistory     []task.PollObservation     `json:"claim_poll_history,omitempty"`
}

// Output preserves original content; the store must never normalize it.
type Output struct {
	Name         string `json:"name"`
	Kind         string `json:"kind"`
	Content      string `json:"content"`
	SHA256       string `json:"sha256"`
	BaseRevision string `json:"base_revision,omitempty"`
}

// Result is immutable, named evidence from a verified session action.
type Result struct {
	CompleteTask     bool                             `json:"complete_task"`
	TestReport       string                           `json:"test_report,omitempty"`
	TestReportSource string                           `json:"test_report_source,omitempty"`
	Repositories     map[string]task.RepositoryCommit `json:"repositories,omitempty"`
	RespondingTo     []string                         `json:"responding_to,omitempty"`
	ID               string                           `json:"id"`
	TaskID           string                           `json:"task_id"`
	Namespace        string                           `json:"namespace"`
	MemberID         string                           `json:"member_id"`
	Role             string                           `json:"role"`
	WorkKey          string                           `json:"work_key,omitempty"`
	Outcome          string                           `json:"outcome"`
	Outputs          []Output                         `json:"outputs"`
	References       []string                         `json:"references,omitempty"`
	Limitations      string                           `json:"limitations,omitempty"`
	ActionID         string                           `json:"action_id"`
	CreatedAt        time.Time                        `json:"created_at"`
}

// ResultRef keeps the bounded parent graph independent of result body sizes.
type ResultRef struct {
	ID       string `json:"id"`
	MemberID string `json:"member_id"`
	Role     string `json:"role"`
	WorkKey  string `json:"work_key,omitempty"`
	Outcome  string `json:"outcome"`
}

// Action saves a tool effect and reply before communicating acknowledgement.
type Action struct {
	Retired     bool           `json:"retired,omitempty"`
	ExecutionID string         `json:"execution_id,omitempty"`
	ID          string         `json:"id"`
	MemberID    string         `json:"member_id"`
	Reply       task.ToolReply `json:"reply"`
	// Dispatch counters record intents and conclusive failures before provider dispatch.
	ReplyDispatches    int64  `json:"reply_dispatches,omitempty"`
	ReplyNotDispatched int64  `json:"reply_not_dispatched,omitempty"`
	ReplyAttempted     bool   `json:"reply_attempted"`
	ReplyConfirmed     bool   `json:"reply_confirmed"`
	Held               bool   `json:"held"`
	Reason             string `json:"reason,omitempty"`
}

// Delivery is the durable outbox for caller messages, peer messages and handoffs.
type Delivery struct {
	OriginDeliveryID     string       `json:"origin_delivery_id,omitempty"`
	SupersededBy         string       `json:"superseded_by,omitempty"`
	RecipientExecutionID string       `json:"recipient_execution_id,omitempty"`
	RequiresResponse     bool         `json:"requires_response"`
	Responded            bool         `json:"responded"`
	ID                   string       `json:"id"`
	SenderID             string       `json:"sender_id"`
	RecipientID          string       `json:"recipient_id"`
	Message              task.Message `json:"message"`
	// Each dispatch intent is retryable only after its pre-mutation failure is saved.
	Dispatches    int64  `json:"dispatches,omitempty"`
	NotDispatched int64  `json:"not_dispatched,omitempty"`
	Attempted     bool   `json:"attempted"`
	Confirmed     bool   `json:"confirmed"`
	Held          bool   `json:"held"`
	Reason        string `json:"reason,omitempty"`
}

// CallerMessage preserves an idempotent follow-up receipt.
type CallerMessage struct {
	ID        string    `json:"id"`
	Key       string    `json:"key"`
	Digest    string    `json:"digest"`
	CreatedAt time.Time `json:"created_at"`
}

// HasCurrentFinalResult reports whether task completion was accepted for the
// current work revision, including while native acknowledgement is pending.
func (r Record) HasCurrentFinalResult() bool {
	return r.LatestResultID != "" && r.CompletedRevision == r.WorkRevision
}

// Record holds graph metadata; result bodies are addressed separately by immutable result IDs.
type Record struct {
	Checkout          []string                           `json:"checkout"`
	WorkBoard         *task.WorkBoard                    `json:"work_board,omitempty"`
	Repositories      map[string]task.RepositorySnapshot `json:"repositories,omitempty"`
	Acceptance        []string                           `json:"acceptance,omitempty"`
	ExecutionBackend  string                             `json:"execution_backend,omitempty"`
	CallerIdentity    string                             `json:"caller_identity,omitempty"`
	FrozenBindings    map[string]task.Binding            `json:"frozen_bindings,omitempty"`
	AdmissionHeld     bool                               `json:"admission_held,omitempty"`
	WorkRevision      int64                              `json:"work_revision"`
	CompletedRevision int64                              `json:"completed_revision"`
	ID                string                             `json:"id"`
	Namespace         string                             `json:"namespace"`
	Revision          int64                              `json:"revision"`
	State             string                             `json:"state"`
	Workflow          task.Workflow                      `json:"workflow"`
	Text              string                             `json:"text"`
	CreatedAt         time.Time                          `json:"created_at"`
	UpdatedAt         time.Time                          `json:"updated_at"`
	Deadline          time.Time                          `json:"deadline"`
	StopRequested     bool                               `json:"stop_requested"`
	Members           []Member                           `json:"members"`
	Results           []ResultRef                        `json:"results"`
	Actions           []Action                           `json:"actions"`
	Deliveries        []Delivery                         `json:"deliveries"`
	Messages          []CallerMessage                    `json:"messages"`
	LatestResultID    string                             `json:"latest_result_id,omitempty"`
	Reason            string                             `json:"reason,omitempty"`
}

// Store commits graph effects, immutable results and outbox state atomically.
type Store interface {
	Replay(context.Context, string, string, string) (Record, bool, error)
	Create(context.Context, Record, string, string) (Record, bool, error)
	Get(context.Context, string, string) (Record, error)
	Save(context.Context, Record, int64) (Record, error)
	Commit(context.Context, Record, int64, []Result) (Record, error)
	Result(context.Context, string, string, string) (Result, error)
	TryLock(context.Context, string) (func() error, bool, error)
}
