package task

// HasUnpolledCleanupClaim identifies work discovered solely for shutdown.
// It is neither a poll receipt nor proof that cleanup has finished.
func HasUnpolledCleanupClaim(r Record) bool {
	b := r.Workflow.Binding
	if b.Provider != "anthropic" || !UsesSandbox(b) || !observedNativeID(b.EnvironmentID) ||
		(r.RuntimeEnvironmentID != "" && r.RuntimeEnvironmentID != b.EnvironmentID) ||
		!r.StopRequested || !r.CreateAttempted || !observedNativeID(r.SessionID) ||
		!observedNativeID(r.Claim.ID) || r.Claim.SessionID != r.SessionID ||
		r.Claim.Secret != "" || r.Claim.ExpectedLastHeartbeat != "" ||
		r.ClaimAttempted || r.ClaimObservation != nil || r.ClaimAcknowledged ||
		r.ComputeAttempted || r.RuntimeConnected || r.Worker != (WorkerReceipt{}) ||
		r.SandboxName != "" || r.SandboxUID != "" || r.WorkSecretName != "" ||
		r.WorkSecretUID != "" || r.NetworkPolicyUID != "" || r.WorkspacePod != nil ||
		len(r.PodRestarts) != 0 || len(r.PodToolRecovery) != 0 {
		return false
	}
	for _, prior := range r.ClaimPollHistory {
		if prior.ConfirmsEmptyQueue() {
			continue
		}
		if !prior.ConfirmsRetiredWork() || prior.EnvironmentID != b.EnvironmentID ||
			prior.SessionID == r.SessionID || prior.WorkID == r.Claim.ID {
			return false
		}
	}
	return true
}

// AlreadyRetiredPoll prevents a redelivery loop if the provider returns the
// same terminal work again despite the reclaim threshold.
func AlreadyRetiredPoll(history []PollObservation, incoming PollObservation) bool {
	for _, prior := range history {
		if prior.EnvironmentID == incoming.EnvironmentID && prior.WorkID == incoming.WorkID &&
			prior.SessionID == incoming.SessionID && prior.ConfirmsRetiredWork() {
			return true
		}
	}
	return false
}

// HasClaimSecretEvidence reports whether the original poll authorizes this
// execution to save and use its work secret. The secret travels separately.
func HasClaimSecretEvidence(record Record) bool {
	if record.Workflow.Binding.Provider != "anthropic" || !UsesSandbox(record.Workflow.Binding) ||
		!record.ClaimAttempted || record.Claim.ID == "" || record.StopRequested ||
		(record.State != Claiming && record.State != Launching) || !ReceivedOwnedClaim(record) {
		return false
	}
	o := record.ClaimObservation
	return o.SecretPresent && !o.Acknowledged && o.Failure == "" && (o.State == "starting" || o.State == "queued")
}

// ReceivedOwnedClaim proves only that the original poll returned a recognized
// work item for this exact session and environment. It grants no execution or
// cleanup authority by itself; fresh readback and publication fences still apply.
func ReceivedOwnedClaim(record Record) bool {
	o := record.ClaimObservation
	if o == nil || o.Disposition != "" || !o.Received || o.HTTPStatus < 200 || o.HTTPStatus >= 300 ||
		!observedNativeID(o.WorkID) || !observedNativeID(record.SessionID) || o.SessionID != record.SessionID ||
		!observedNativeID(o.EnvironmentID) || o.EnvironmentID != record.Workflow.Binding.EnvironmentID {
		return false
	}
	if record.Claim != (Claim{}) && (record.Claim.ID != o.WorkID || record.Claim.SessionID != o.SessionID) {
		return false
	}
	switch o.Failure {
	case "", "unexpected_state", "already_acknowledged", "missing_secret":
	default:
		return false
	}
	switch o.State {
	case "queued", "starting", "active", "stopping", "stopped":
		return true
	default:
		return false
	}
}
