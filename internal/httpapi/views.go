package httpapi

import (
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
)

type checkoutResponse struct {
	Access     string `json:"access"`
	Branch     string `json:"branch"`
	BaseCommit string `json:"base_commit"`
}

type memberResponse struct {
	Checkpoint           *workflow.Checkpoint        `json:"checkpoint,omitempty"`
	CreateFailure        *task.SessionCreateFailure  `json:"create_failure,omitempty"`
	Repositories         map[string]checkoutResponse `json:"repositories,omitempty"`
	ResourcesRetained    bool                        `json:"resources_retained,omitempty"`
	ClaimPollHistory     []task.PollObservation      `json:"claim_poll_history,omitempty"`
	ClaimObservation     *task.PollObservation       `json:"claim_observation,omitempty"`
	RecoveryCause        string                      `json:"recovery_cause,omitempty"`
	ExecutionID          string                      `json:"execution_id,omitempty"`
	Attempt              int64                       `json:"attempt,omitempty"`
	PriorExecutions      []workflow.ExecutionRef     `json:"prior_executions,omitempty"`
	ID                   string                      `json:"id"`
	ParentMemberID       string                      `json:"parent_member_id,omitempty"`
	Role                 string                      `json:"role"`
	WorkKey              string                      `json:"work_key,omitempty"`
	Provider             string                      `json:"provider"`
	Account              string                      `json:"account"`
	Profile              string                      `json:"profile"`
	AgentID              string                      `json:"agent_id"`
	EnvironmentID        string                      `json:"environment_id"`
	RuntimeEnvironmentID string                      `json:"runtime_environment_id,omitempty"`
	Mode                 string                      `json:"mode,omitempty"`
	Dependencies         []string                    `json:"dependencies,omitempty"`
	State                task.State                  `json:"state"`
	SessionID            string                      `json:"session_id,omitempty"`
	SandboxName          string                      `json:"sandbox_name,omitempty"`
	ResultID             string                      `json:"result_id,omitempty"`
	Outcome              string                      `json:"outcome,omitempty"`
	Reason               string                      `json:"reason,omitempty"`
	StopRequested        bool                        `json:"stop_requested"`
	AwaitingResponse     bool                        `json:"awaiting_response"`
	ProtocolHeld         bool                        `json:"protocol_held"`
}

type deliveryResponse struct {
	ID               string `json:"id"`
	SenderID         string `json:"sender_id"`
	RecipientID      string `json:"recipient_id"`
	Attempted        bool   `json:"attempted"`
	Confirmed        bool   `json:"confirmed"`
	LogicalReceived  bool   `json:"logical_received"`
	SupersededBy     string `json:"superseded_by,omitempty"`
	RequiresResponse bool   `json:"requires_response"`
	Responded        bool   `json:"responded"`
	Held             bool   `json:"held"`
	Reason           string `json:"reason,omitempty"`
}

type repositoryResponse struct {
	Access       string `json:"access"`
	URL          string `json:"url"`
	RequestedRef string `json:"requested_ref"`
	Revision     string `json:"revision"`
}

type workflowResponse struct {
	Checkout       []string                      `json:"checkout"`
	ReviewRequired bool                          `json:"review_required"`
	Repositories   map[string]repositoryResponse `json:"repositories,omitempty"`
	WorkBoard      *task.WorkBoard               `json:"work_board,omitempty"`

	CleanupState      string               `json:"cleanup_state,omitempty"`
	ID                string               `json:"id"`
	Namespace         string               `json:"namespace"`
	Workflow          string               `json:"workflow"`
	State             string               `json:"state"`
	WorkRevision      int64                `json:"work_revision"`
	CompletedRevision int64                `json:"completed_revision"`
	CreatedAt         time.Time            `json:"created_at"`
	UpdatedAt         time.Time            `json:"updated_at"`
	Deadline          time.Time            `json:"deadline"`
	StopRequested     bool                 `json:"stop_requested"`
	Members           []memberResponse     `json:"members"`
	Results           []workflow.ResultRef `json:"results"`
	Deliveries        []deliveryResponse   `json:"deliveries"`
	LatestResultID    string               `json:"latest_result_id,omitempty"`
	Reason            string               `json:"reason,omitempty"`
}

type workflowResultResponse struct {
	CompleteTask     bool                             `json:"complete_task"`
	TestReport       string                           `json:"test_report,omitempty"`
	TestReportSource string                           `json:"test_report_source,omitempty"`
	Repositories     map[string]task.RepositoryCommit `json:"repositories,omitempty"`
	ID               string                           `json:"id"`
	TaskID           string                           `json:"task_id"`
	MemberID         string                           `json:"member_id"`
	Role             string                           `json:"role"`
	WorkKey          string                           `json:"work_key,omitempty"`
	Outcome          string                           `json:"outcome"`
	Outputs          []workflow.Output                `json:"outputs"`
	References       []string                         `json:"references,omitempty"`
	RespondingTo     []string                         `json:"responding_to,omitempty"`
	Limitations      string                           `json:"limitations,omitempty"`
	CreatedAt        time.Time                        `json:"created_at"`
}
