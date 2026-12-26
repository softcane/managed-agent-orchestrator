package task

// HasClaimSecretEvidence reports whether the original poll authorizes this
// execution to save and use its work secret. The secret travels separately.
func HasClaimSecretEvidence(record Record) bool {
	if record.Workflow.Binding.Provider != "anthropic" || !IsSelfHosted(record.Workflow.Binding) ||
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
