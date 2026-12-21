// Package task defines the durable single-assignment execution contract.
package task

import (
	"context"
	"errors"
	"time"
)

// MaxTextBytes bounds caller input stored for one task.
const MaxTextBytes = 32 << 10

// MaxResultBytes bounds one named output.
const MaxResultBytes = 256 << 10

// Domain errors are safe classifications; they never contain credential material.
var (
	ErrNotFound    = errors.New("task: not found")
	ErrConflict    = errors.New("task: conflicting request or revision")
	ErrCapacity    = errors.New("task: environment already has an active task")
	ErrInvalid     = errors.New("task: invalid request")
	ErrUnavailable = errors.New("task: dependency unavailable")
	ErrUnknown     = errors.New("task: operation outcome unknown")
)

// State is the persisted execution phase.
type State string

// Execution states distinguish saved results, cleanup, and recovery holds.
const (
	Accepted  State = "accepted"
	Creating  State = "creating"
	Claiming  State = "claiming"
	Launching State = "launching"
	Running   State = "running"
	Completed State = "completed"
	Stopping  State = "stopping"
	Closed    State = "closed"
	Held      State = "held"
)

// SecretReference selects a credential key without retaining its value.
type SecretReference struct {
	Name string `json:"name"`
	Key  string `json:"key"`
}

// Binding is an accepted snapshot. It contains credential references, never values.
type Binding struct {
	// ContractVersion fences historical execution policies from the current API.
	ContractVersion       string          `json:"contract_version,omitempty"`
	QueueScope            string          `json:"queue_scope,omitempty"`
	Provider              string          `json:"provider"`
	Mode                  string          `json:"mode,omitempty"`
	Account               string          `json:"account"`
	RuntimeScope          string          `json:"runtime_scope"`
	AgentID               string          `json:"agent_id"`
	AgentVersion          int64           `json:"agent_version"`
	EnvironmentID         string          `json:"environment_id"`
	ProfileName           string          `json:"profile_name"`
	ProfileUID            string          `json:"profile_uid"`
	ProfileGeneration     int64           `json:"profile_generation"`
	AgentUID              string          `json:"agent_uid,omitempty"`
	AgentGeneration       int64           `json:"agent_generation,omitempty"`
	EnvironmentUID        string          `json:"environment_uid,omitempty"`
	EnvironmentGeneration int64           `json:"environment_generation,omitempty"`
	TemplateSpec          string          `json:"template_spec,omitempty"`
	TemplateName          string          `json:"template_name"`
	TemplateUID           string          `json:"template_uid,omitempty"`
	TemplateGeneration    int64           `json:"template_generation,omitempty"`
	ContainerName         string          `json:"container_name"`
	WorkingDirectory      string          `json:"working_directory"`
	CredentialRef         SecretReference `json:"credential_ref"`
	TimeoutSeconds        int64           `json:"timeout_seconds"`
	BudgetUSDCents        int64           `json:"budget_usd_cents,omitempty"`
	Review                string          `json:"review,omitempty"`
	ContainerSize         string          `json:"container_size,omitempty"`
	ProviderConfig        string          `json:"provider_config,omitempty"`
}

// Workflow freezes the declared output and accepted execution binding.
type Workflow struct {
	Repositories        map[string]RepositoryCheckout `json:"repositories,omitempty"`
	InspectionRetention bool                          `json:"inspection_retention,omitempty"`
	ContractVersion     string                        `json:"contract_version,omitempty"`
	Timeout             time.Duration                 `json:"timeout,omitempty"`
	Policy              *Policy                       `json:"policy,omitempty"`

	Name         string `json:"name"`
	UID          string `json:"uid"`
	Generation   int64  `json:"generation"`
	Instructions string `json:"instructions"`

	Binding      Binding           `json:"binding"`
	OutputKinds  map[string]string `json:"output_kinds,omitempty"`
	Roles        []Role            `json:"roles,omitempty"`
	RequiredWork []WorkItem        `json:"required_work,omitempty"`

	Role             string `json:"role,omitempty"`
	CloseAfterResult bool   `json:"close_after_result,omitempty"`
}

// Input is the caller request whose contents determine idempotent replay.
type Input struct {
	Checkout     []string                   `json:"checkout"`
	Workflow     string                     `json:"workflow"`
	Text         string                     `json:"text"`
	WorkBoard    *WorkBoard                 `json:"work_board,omitempty"`
	Repositories map[string]RepositoryInput `json:"repositories,omitempty"`
	Acceptance   []string                   `json:"acceptance,omitempty"`
}

// Claim identifies reserved provider work. Secret is absent from public JSON.
// Durable stores must persist it separately with authenticated encryption.
type Claim struct {
	ExpectedLastHeartbeat string `json:"expected_last_heartbeat,omitempty"`
	ID                    string `json:"id"`
	SessionID             string `json:"session_id"`
	Secret                string `json:"-"`
}

// PollObservation preserves allowlisted poll diagnostics without credential bytes.
// Received means a complete response was parsed, including explicit empty queue
// receipts.
type PollObservation struct {
	Disposition   string `json:"disposition,omitempty"`
	Received      bool   `json:"received"`
	WorkID        string `json:"work_id,omitempty"`
	SessionID     string `json:"session_id,omitempty"`
	EnvironmentID string `json:"environment_id,omitempty"`
	State         string `json:"state,omitempty"`
	Acknowledged  bool   `json:"acknowledged"`
	SecretPresent bool   `json:"secret_present"`
	Failure       string `json:"failure,omitempty"`
	HTTPStatus    int    `json:"http_status,omitempty"`
}

// MaxClaimPollHistory bounds empty and safely retired poll receipts per execution.
const MaxClaimPollHistory = 256

// ConfirmsEmptyQueue identifies a complete empty response, not missing evidence.
func (o PollObservation) ConfirmsEmptyQueue() bool {
	return o.Disposition == "" && o.Received && (o.HTTPStatus == 200 || o.HTTPStatus == 204) && o.Failure == "empty" &&
		o.WorkID == "" && o.SessionID == "" && o.EnvironmentID == "" && o.State == "" && !o.Acknowledged && !o.SecretPresent
}

// RetiredWork is an administrator-authorized exact retired work identity.
type RetiredWork struct {
	EnvironmentID string `json:"environment_id"`
	WorkID        string `json:"work_id"`
	SessionID     string `json:"session_id"`
}

// CrossTaskRetiredDisposition marks a stopped claim owned by a different closed task.
const CrossTaskRetiredDisposition = "closed_cross_task_predecessor"

// ConfirmsRetiredWork identifies a fully received stopped response that has
// additionally passed exact ownership policy and independent terminal readback.
func (o PollObservation) ConfirmsRetiredWork() bool {
	return o.Received && o.HTTPStatus >= 200 && o.HTTPStatus < 300 &&
		observedNativeID(o.WorkID) && observedNativeID(o.SessionID) && observedNativeID(o.EnvironmentID) &&
		o.State == "stopped" && (o.Failure == "unexpected_state" || o.Failure == "") &&
		(o.Disposition == "closed_predecessor" || o.Disposition == "operator_verified_retired" || o.Disposition == "retained_predecessor" || o.Disposition == CrossTaskRetiredDisposition)
}

// Retires verifies that a classified receipt preserves every original poll field.
func (o PollObservation) Retires(previous PollObservation) bool {
	if !o.ConfirmsRetiredWork() || previous.Disposition != "" {
		return false
	}
	o.Disposition = ""
	return o == previous
}

// RetiredClaimOwner proves a poll refers to a previously closed owned execution.
type RetiredClaimOwner interface {
	RetiredClaimOwner(context.Context, Record, PollObservation) (bool, error)
}

// CrossTaskRetiredClaimOwner checks durable ownership in the native queue across task boundaries.
type CrossTaskRetiredClaimOwner interface {
	CrossTaskRetiredClaimOwner(context.Context, Record, PollObservation) (bool, error)
}

// RetiredClaimPolicy supplies administrator-approved exact retired identities.
type RetiredClaimPolicy interface {
	KnownRetiredClaim(Binding, PollObservation) bool
}

// RetiredClaimInspector verifies exact stopped work and deleted session readback.
// It performs no poll, acknowledgement, stop, or other mutation.
type RetiredClaimInspector interface {
	VerifyRetiredClaim(context.Context, Binding, Claim) (bool, error)
}

func observedNativeID(id string) bool {
	if len(id) == 0 || len(id) > 128 {
		return false
	}
	for _, c := range id {
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') && c != '_' && c != '-' {
			return false
		}
	}
	return true
}

// ClaimObserver supplements one mutating poll with safe immutable evidence.
// Implementations must omit raw errors, response bodies and secret values.
type ClaimObserver interface {
	ObserveClaim(context.Context, Binding) (Claim, bool, PollObservation, error)
}

// Result preserves a named output and its provider provenance.
type Result struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	Kind      string `json:"kind"`
	Content   string `json:"content"`
	SHA256    string `json:"sha256"`
	EventID   string `json:"event_id"`
	ToolUseID string `json:"tool_use_id"`
}

// Record is durable task state; its Claim secret is never public JSON.
type Record struct {
	PauseRevision     int64                 `json:"pause_revision,omitempty"`
	PauseStage        PauseStage            `json:"pause_stage,omitempty"`
	ResourcesRetained bool                  `json:"resources_retained,omitempty"`
	PurgeRequested    bool                  `json:"purge_requested,omitempty"`
	ClaimPollHistory  []PollObservation     `json:"claim_poll_history,omitempty"`
	ClaimObservation  *PollObservation      `json:"claim_observation,omitempty"`
	CreateFailure     *SessionCreateFailure `json:"create_failure,omitempty"`

	ExecutionBackend     string    `json:"execution_backend,omitempty"`
	WorkItemID           string    `json:"work_item_id,omitempty"`
	Attempt              int64     `json:"attempt,omitempty"`
	RuntimeTerminal      bool      `json:"runtime_terminal,omitempty"`
	ID                   string    `json:"id"`
	ParentID             string    `json:"parent_id,omitempty"`
	Namespace            string    `json:"namespace"`
	Revision             int64     `json:"revision"`
	State                State     `json:"state"`
	Workflow             Workflow  `json:"workflow"`
	Text                 string    `json:"text"`
	CreatedAt            time.Time `json:"created_at"`
	UpdatedAt            time.Time `json:"updated_at"`
	Deadline             time.Time `json:"deadline"`
	StopRequested        bool      `json:"stop_requested"`
	CreateAttempted      bool      `json:"create_attempted"`
	ClaimAttempted       bool      `json:"claim_attempted"`
	ClaimAcknowledged    bool      `json:"claim_acknowledged"`
	ComputeAttempted     bool      `json:"compute_attempted"`
	RuntimeConnected     bool      `json:"runtime_connected"`
	ReplyAttempted       bool      `json:"reply_attempted"`
	ReplyConfirmed       bool      `json:"reply_confirmed"`
	SessionID            string    `json:"session_id,omitempty"`
	RuntimeEnvironmentID string    `json:"runtime_environment_id,omitempty"`
	RuntimeRemoteURL     string    `json:"runtime_remote_url,omitempty"`
	Claim                Claim     `json:"claim"`
	SandboxName          string    `json:"sandbox_name,omitempty"`
	SandboxUID           string    `json:"sandbox_uid,omitempty"`
	WorkSecretName       string    `json:"work_secret_name,omitempty"`
	NetworkPolicyUID     string    `json:"network_policy_uid,omitempty"`
	WorkSecretUID        string    `json:"work_secret_uid,omitempty"`
	Result               *Result   `json:"result,omitempty"`
	Reason               string    `json:"reason,omitempty"`

	WorkspacePod    *PodIdentity                 `json:"workspace_pod,omitempty"`
	PodRestarts     []FailedPod                  `json:"pod_restarts,omitempty"`
	PodToolRecovery map[string][]InterruptedTool `json:"pod_tool_recovery,omitempty"`
}

// Session identifies one verified provider session.
type Session struct {
	ID            string
	EnvironmentID string
	RemoteURL     string
}

// CreateRequest carries frozen identity and initial input to the provider.
type CreateRequest struct {
	TaskID       string
	ParentTaskID string
	Namespace    string
	Workflow     Workflow
	Text         string
}

// Observation reports provider evidence, separately from compute readiness.
type Observation struct {
	Connected bool
	Failed    bool
}

// Runtime uses the configured account; Binding.Account must match it.
// Mutations must not be automatically retried on transport failure.
type Runtime interface {
	ValidateBinding(Binding) error
	Verify(context.Context, Binding) (Binding, error)
	Create(context.Context, CreateRequest) (Session, error)
	Find(context.Context, CreateRequest) (Session, bool, error)
	Claim(context.Context, Binding) (Claim, bool, error)
	Acknowledge(context.Context, Binding, Claim) error
	StopWork(context.Context, Binding, Claim) error
	Observe(context.Context, CreateRequest, string, Claim) (Observation, error)
	Close(context.Context, CreateRequest, string) error
}

// ClaimInspector recovers only a uniquely verified work identity for cleanup.
// It performs read-only inspection, never polling, claiming, or acknowledgement.
// Missing or incomplete evidence is not proof that no work exists; callers hold.
type ClaimInspector interface {
	FindClaim(context.Context, Binding, string) (Claim, bool, error)
}

// Catalog resolves a namespaced workflow without taking resource ownership.
type Catalog interface {
	Resolve(context.Context, string, string) (Workflow, error)
}

// PodIdentity identifies an owned Pod and its verified workspace claim.
type PodIdentity struct {
	Name         string `json:"name"`
	UID          string `json:"uid"`
	WorkspaceUID string `json:"workspace_uid,omitempty"`
}

// FailedPod identifies a terminated or disappeared Pod.
type FailedPod = PodIdentity

// PodRestarter replaces only a verified failed Pod, retaining its Sandbox.
type PodRestarter interface {
	RestartPod(context.Context, Record, FailedPod) error
}

// SandboxObservation returns pinned resource identities and compute readiness.
type SandboxObservation struct {
	Pod              *PodIdentity
	FailedPod        *FailedPod
	Name             string
	UID              string
	SecretName       string
	SecretUID        string
	NetworkPolicyUID string
	Ready            bool
	Issue            SandboxIssue
}

// SandboxIssue classifies observed compute state without exposing cluster messages.
type SandboxIssue uint8

// Sandbox issues distinguish pending Pods, startup failures, and rejected creates.
const (
	SandboxPodPending SandboxIssue = iota + 1
	SandboxPodObservationUnavailable
	SandboxUnschedulable
	SandboxImagePullFailed
	SandboxContainerConfigError
	SandboxContainerStartFailed
	SandboxContainerTerminated
	SandboxNotReady
	SandboxCreateForbidden
	SandboxCreateInvalid
)

func (issue SandboxIssue) reason() string {
	switch issue {
	case SandboxPodPending:
		return "sandbox_pod_pending"
	case SandboxPodObservationUnavailable:
		return "sandbox_pod_observation_unavailable"
	case SandboxUnschedulable:
		return "sandbox_unschedulable"
	case SandboxImagePullFailed:
		return "sandbox_image_pull_failed"
	case SandboxContainerConfigError:
		return "sandbox_container_config_error"
	case SandboxContainerStartFailed:
		return "sandbox_container_start_failed"
	case SandboxContainerTerminated:
		return "sandbox_container_terminated"
	case SandboxNotReady:
		return "sandbox_not_ready"
	case SandboxCreateForbidden:
		return "sandbox_create_forbidden"
	case SandboxCreateInvalid:
		return "sandbox_create_invalid"
	default:
		return ""
	}
}

// These classifications preserve the domain error class alongside a fixed
// reason for workspace preparation. They carry no command or stream output.
var (
	ErrWorkspaceExecForbidden   = errors.New("workspace exec forbidden")
	ErrWorkspaceHelperFailed    = errors.New("workspace helper failed")
	ErrWorkspaceInvalidResponse = errors.New("workspace helper invalid response")
	ErrWorkspaceIdentityMissing = errors.New("workspace helper pod identity missing")
)

// WorkspaceFailureReason returns a safe task reason for a known workspace error.
func WorkspaceFailureReason(err error) string {
	switch {
	case errors.Is(err, ErrWorkspaceExecForbidden):
		return "workspace_exec_forbidden"
	case errors.Is(err, ErrWorkspaceHelperFailed):
		return "workspace_helper_failed"
	case errors.Is(err, ErrWorkspaceInvalidResponse):
		return "workspace_helper_invalid_response"
	case errors.Is(err, ErrWorkspaceIdentityMissing):
		return "workspace_helper_identity_missing"
	default:
		return "workspace_preparation_pending"
	}
}

// Compute creates deterministic requests and verifies their ownership on replay.
// Delete returns true only after sandbox, policy and owned secret absence are confirmed.
type Compute interface {
	Ensure(context.Context, Record) (SandboxObservation, error)
	Delete(context.Context, Record) (bool, error)
}

// Store persists accepted work, revisions and task-specific execution locks.
type Store interface {
	Create(context.Context, Record) (Record, error)
	Get(context.Context, string, string) (Record, error)
	Save(context.Context, Record, int64) (Record, error)
	TryLock(context.Context, string) (func() error, bool, error)
}
