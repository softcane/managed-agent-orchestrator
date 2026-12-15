package task

import "context"

// Hosted and SelfHosted select provider-managed or requested execution compute.
const (
	Hosted     = "Hosted"
	SelfHosted = "SelfHosted"
	// DeadlineContract identifies the persisted single-deadline execution contract.
	DeadlineContract = "task-timeout-git-v2"
)

// UsesTaskDeadline identifies stored records using the current execution contract.
func UsesTaskDeadline(contract string) bool {
	return contract == DeadlineContract || contract == "task-timeout-v1"
}

// Role is a frozen assignment recipe. Its Profile resolves when work is accepted.
type Role struct {
	Name             string            `json:"name"`
	ProfileName      string            `json:"profile_name"`
	Instructions     string            `json:"instructions"`
	OutputKinds      map[string]string `json:"output_kinds"`
	DependsOn        []string          `json:"depends_on,omitempty"`
	DelegateRoles    []string          `json:"delegate_roles,omitempty"`
	CloseAfterResult bool              `json:"close_after_result,omitempty"`
}

// WorkItem declares work that successful task completion must account for.
type WorkItem struct {
	Key  string `json:"key"`
	Role string `json:"role"`
}

// ToolCall is provider-verified root-session provenance, never supplied by arguments.
type ToolCall struct {
	ID        string `json:"id"`
	TurnID    string `json:"turn_id,omitempty"`
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

// ToolReply is the durable application result for exactly one native tool call.
type ToolReply struct {
	Call    ToolCall `json:"call"`
	Content string   `json:"content"`
	IsError bool     `json:"is_error"`
}

// Message is a stable, caller-owned delivery identity and exact text.
type Message struct {
	ID   string `json:"id"`
	Text string `json:"text"`
}

// TeamRuntime supports durable application-managed coordination between sessions.
// HasReply/HasMessage return false for missing evidence, never permission to retry
// an already-attempted mutation. Each operation verifies frozen session ownership.
// SubmitReply and SendMessage return nil only when the provider has accepted the
// submitted payload. Acceptance does not imply model consumption or task completion.
type TeamRuntime interface {
	Runtime
	ListCalls(context.Context, CreateRequest, string) ([]ToolCall, error)
	SubmitReply(context.Context, CreateRequest, string, ToolReply) error
	HasReply(context.Context, CreateRequest, string, ToolReply) (bool, error)
	SendMessage(context.Context, CreateRequest, string, Message) error
	HasMessage(context.Context, CreateRequest, string, Message) (bool, error)
}

// ProfileCatalog resolves policy and resource identities at assignment acceptance.
type ProfileCatalog interface {
	Catalog
	ResolveProfile(context.Context, string, string) (Binding, error)
}

// IsSelfHosted preserves the original unqualified mode for existing records.
func IsSelfHosted(binding Binding) bool { return binding.Mode == "" || binding.Mode == SelfHosted }

// Outputs returns the declared named outputs.
func Outputs(workflow Workflow) map[string]string { return workflow.OutputKinds }
