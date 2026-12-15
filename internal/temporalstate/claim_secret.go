package temporalstate

import "github.com/softcane/managed-agent-orchestrator/internal/task"

// executionClaimSecret is a sidecar for the encrypted Temporal data converter.
// Task records and generic state projections omit it.
type executionClaimSecret string

func (executionClaimSecret) String() string   { return "[redacted]" }
func (executionClaimSecret) GoString() string { return "[redacted]" }

func (s *State) setExecutionClaimSecret(id string, secret executionClaimSecret) {
	if secret == "" {
		delete(s.ExecutionClaimSecrets, id)
		return
	}
	if s.ExecutionClaimSecrets == nil {
		s.ExecutionClaimSecrets = make(map[string]executionClaimSecret)
	}
	s.ExecutionClaimSecrets[id] = secret
}

func (s *State) executionResponse(record task.Record) Response {
	return Response{
		Execution: ptr(clone(record)), ClaimSecret: s.ExecutionClaimSecrets[record.ID], Found: true,
	}
}

func (r Response) privateExecution() task.Record {
	record := *r.Execution
	record.Claim.Secret = string(r.ClaimSecret)
	return record
}

// A new secret must come from the original matching queue response. Cleanup
// discovery, another assignment, and a legacy outcome cannot add a secret.
func hasOriginalClaimSecretEvidence(record task.Record) bool {
	if record.Workflow.Binding.Provider != "anthropic" || !task.IsSelfHosted(record.Workflow.Binding) ||
		!record.ClaimAttempted || record.Claim.ID == "" || record.StopRequested ||
		(record.State != task.Claiming && record.State != task.Launching) ||
		!task.ReceivedOwnedClaim(record) {
		return false
	}
	o := record.ClaimObservation
	return o.SecretPresent && !o.Acknowledged && o.Failure == "" && (o.State == "starting" || o.State == "queued")
}
