package task

import "context"

// InterruptedTool records a call owned by the failed connector, without its input.
type InterruptedTool struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	ThreadID  string `json:"thread_id,omitempty"`
	Attempted bool   `json:"attempted,omitempty"`
	Confirmed bool   `json:"confirmed,omitempty"`
}

// PodRecoverySnapshot combines native call evidence with the old worker lease fence.
type PodRecoverySnapshot struct {
	Tools         []InterruptedTool
	LastHeartbeat string
}

// InterruptedToolRuntime settles failed-worker calls without executing them again.
type InterruptedToolRuntime interface {
	PreparePodRecovery(context.Context, CreateRequest, string, Claim) (PodRecoverySnapshot, error)
	InterruptedToolSettled(context.Context, CreateRequest, string, Claim, InterruptedTool) (bool, error)
	ReportInterruptedTool(context.Context, CreateRequest, string, Claim, InterruptedTool) error
}
