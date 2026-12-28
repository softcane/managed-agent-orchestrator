package temporalstate

import (
	"reflect"
	"slices"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

func queueHeld(record task.Record) bool {
	if record.Workflow.Binding.Provider != "anthropic" || !task.UsesSandbox(record.Workflow.Binding) {
		return false
	}
	if !record.ClaimAttempted && record.ClaimObservation == nil {
		return record.State == task.Closed && record.CreateAttempted && !cleanupRetirementEligible(record)
	}
	return !task.ReceivedOwnedClaim(record)
}

// A verified cleanup identity can classify a later stopped response, but
// never authorizes a poll, acknowledgement, secret or compute launch.
func cleanupRetirementEligible(r task.Record) bool {
	return r.ExecutionBackend == "temporal" && r.State == task.Closed && r.CleanupVerified &&
		!r.ResourcesRetained && (r.PauseStage == "" || r.PauseStage == task.PauseDeleting) &&
		task.HasUnpolledCleanupClaim(r)
}

func preservesCleanupIdentity(previous, next task.Record) bool {
	if next.State == task.Closed && !next.ResourcesRetained && next.CreateAttempted &&
		!next.ClaimAttempted && next.ClaimObservation == nil && queueHeld(next) {
		return false
	}
	if previous.CleanupVerified {
		return next.CleanupVerified && previous.Claim == next.Claim && cleanupRetirementEligible(next)
	}
	if next.CleanupVerified {
		// Native verification must follow a separately committed discovery.
		return (previous.State != task.Closed || previous.ResourcesRetained && previous.PurgeRequested) &&
			task.HasUnpolledCleanupClaim(previous) &&
			previous.Claim == next.Claim && cleanupRetirementEligible(next)
	}
	if previous.ClaimAttempted {
		return true
	}
	if previous.Claim.ID != "" {
		return previous.Claim == next.Claim && !next.ClaimAttempted && next.ClaimObservation == nil &&
			!next.ClaimAcknowledged && !next.ComputeAttempted && next.Worker == (task.WorkerReceipt{})
	}
	if next.Claim.ID == "" {
		return true
	}
	// Inspection supplies only the work ID and its previously saved session.
	if previous.Claim != (task.Claim{}) || previous.State == task.Closed || next.State != previous.State ||
		previous.SessionID != next.SessionID {
		return false
	}
	previous.Claim = next.Claim
	return task.HasUnpolledCleanupClaim(previous) && task.HasUnpolledCleanupClaim(next)
}

// preservesClaimEvidence retains original responses. Only a new definitive
// empty receipt or a classified terminal receipt can atomically end an intent.
func preservesClaimEvidence(previous, next task.Record) bool {
	if !preservesCleanupIdentity(previous, next) {
		return false
	}
	if previous.ClaimAcknowledged && !next.ClaimAcknowledged {
		return false
	}
	if !previous.ClaimAcknowledged && next.ClaimAcknowledged &&
		(previous.Claim.Secret == "" || !task.HasClaimSecretEvidence(previous)) {
		return false
	}
	if len(next.ClaimPollHistory) < len(previous.ClaimPollHistory) ||
		!slices.Equal(previous.ClaimPollHistory, next.ClaimPollHistory[:len(previous.ClaimPollHistory)]) {
		return false
	}
	appended := len(next.ClaimPollHistory) - len(previous.ClaimPollHistory)
	if appended > 1 {
		return false
	}
	retired := false
	if appended == 1 {
		observation := next.ClaimPollHistory[len(next.ClaimPollHistory)-1]
		if !previous.ClaimAttempted || next.ClaimAttempted || next.ClaimObservation != nil || next.Claim != (task.Claim{}) {
			return false
		}
		switch {
		case observation.ConfirmsEmptyQueue():
			if previous.ClaimObservation != nil {
				return false
			}
		case observation.ConfirmsRetiredWork():
			if task.AlreadyRetiredPoll(previous.ClaimPollHistory, observation) ||
				previous.ClaimObservation == nil || !observation.Retires(*previous.ClaimObservation) ||
				previous.StopRequested || next.StopRequested || previous.State == task.Closed || next.State != task.Claiming ||
				previous.SessionID == "" || observation.SessionID == previous.SessionID ||
				observation.EnvironmentID != previous.Workflow.Binding.EnvironmentID {
				return false
			}
			retired = true
		default:
			return false
		}
	}
	if previous.ClaimObservation != nil && !reflect.DeepEqual(previous.ClaimObservation, next.ClaimObservation) && !retired {
		return false
	}
	if previous.ClaimAttempted && !next.ClaimAttempted && appended != 1 {
		return false
	}
	return next.ClaimObservation == nil || next.ClaimAttempted
}

func preservesRetention(previous, next task.Record) bool {
	if next.PauseStage == task.PauseRetained {
		switch {
		case previous.PauseStage != task.PauseRetained:
			return next.ResourcesRetained && !next.PurgeRequested
		case previous.PurgeRequested:
			return next.PurgeRequested && (!next.ResourcesRetained || previous.ResourcesRetained)
		default:
			return next.ResourcesRetained && previous.ResourcesRetained
		}
	}
	if !previous.Workflow.InspectionRetention {
		return !next.ResourcesRetained && !next.PurgeRequested
	}
	if previous.PurgeRequested && !next.PurgeRequested {
		return false
	}
	if next.PurgeRequested && !previous.PurgeRequested {
		if previous.State == task.Closed {
			return next.State == task.Closed && previous.ResourcesRetained && next.ResourcesRetained
		}
		return next.StopRequested && next.State != task.Closed && !previous.ResourcesRetained && !next.ResourcesRetained
	}
	if previous.ResourcesRetained && !next.ResourcesRetained {
		return previous.PurgeRequested && next.State == task.Closed && next.Claim.Secret == ""
	}
	if !previous.ResourcesRetained && next.ResourcesRetained {
		return !next.PurgeRequested && previous.State != task.Closed && next.State == task.Closed &&
			next.StopRequested && next.Claim.Secret == previous.Claim.Secret
	}
	if previous.State == task.Closed {
		return previous.ClaimAttempted == next.ClaimAttempted && previous.CreateAttempted == next.CreateAttempted &&
			previous.ComputeAttempted == next.ComputeAttempted
	}
	return true
}

func preservesEvidence(previous, next task.Record) bool {
	if !preservesPodRecovery(previous, next) || !preservesCreateFailure(previous, next) {
		return false
	}
	for _, identity := range [...][2]string{
		{previous.SessionID, next.SessionID},
		{previous.RuntimeEnvironmentID, next.RuntimeEnvironmentID},
		{previous.RuntimeRemoteURL, next.RuntimeRemoteURL},
		{previous.Claim.ID, next.Claim.ID},
		{previous.Claim.SessionID, next.Claim.SessionID},
		{previous.SandboxName, next.SandboxName},
		{previous.SandboxUID, next.SandboxUID},
		{previous.WorkSecretName, next.WorkSecretName},
		{previous.WorkSecretUID, next.WorkSecretUID},
		{previous.NetworkPolicyUID, next.NetworkPolicyUID},
	} {
		if identity[0] != "" && identity[0] != identity[1] {
			return false
		}
	}
	if previous.Claim.Secret != next.Claim.Secret {
		initialClaim := previous.Claim.Secret == "" && next.State != task.Closed
		clearingOnClose := next.Claim.Secret == "" && next.State == task.Closed && !next.ResourcesRetained
		if !initialClaim && !clearingOnClose {
			return false
		}
	}
	return previous.Result == nil || (next.Result != nil && *previous.Result == *next.Result)
}

func preservesCreateFailure(previous, next task.Record) bool {
	failure := next.CreateFailure
	if previous.CreateFailure != nil && !reflect.DeepEqual(previous.CreateFailure, failure) {
		return false
	}
	if failure == nil {
		return true
	}
	if !failure.Valid() || !next.CreateAttempted || next.Workflow.Binding.Provider != "openai" {
		return false
	}
	if failure.DefinitelyNotCreated && (next.SessionID != "" || next.RuntimeEnvironmentID != "" || next.RuntimeRemoteURL != "" ||
		next.ClaimAttempted || next.ComputeAttempted || next.SandboxUID != "" || next.Claim.ID != "") {
		return false
	}
	if !failure.DefinitelyNotCreated && next.State == task.Closed && next.SessionID == "" {
		return false
	}
	if previous.CreateFailure != nil {
		return true
	}
	if !previous.CreateAttempted || previous.State != task.Creating || previous.SessionID != "" ||
		next.SessionID != "" || previous.StopRequested || next.StopRequested {
		return false
	}
	if failure.DefinitelyNotCreated {
		return next.State == task.Held && next.Reason == "session_create_rejected"
	}
	return next.State == task.Creating && next.Reason == "session_create_unconfirmed"
}

// Recovery history is authority, not a replaceable observation. Updates
// must not erase the restart budget or undo a confirmed interrupted-tool reply.
func preservesPodRecovery(previous, next task.Record) bool {
	if len(next.PodRestarts) < len(previous.PodRestarts) ||
		!slices.Equal(previous.PodRestarts, next.PodRestarts[:len(previous.PodRestarts)]) {
		return false
	}
	for uid, prior := range previous.PodToolRecovery {
		current, ok := next.PodToolRecovery[uid]
		if !ok || len(prior) != len(current) {
			return false
		}
		for i, call := range prior {
			updated := current[i]
			if call.ID != updated.ID || call.Name != updated.Name ||
				call.ThreadID != updated.ThreadID || call.Confirmed && !updated.Confirmed {
				return false
			}
		}
	}
	if previous.WorkspacePod == nil {
		return true
	}
	if next.WorkspacePod == nil {
		return false
	}
	old, current := *previous.WorkspacePod, *next.WorkspacePod
	if old.UID == current.UID {
		return old == current
	}
	if old.WorkspaceUID == "" || old.WorkspaceUID != current.WorkspaceUID ||
		!slices.Contains(previous.PodRestarts, old) ||
		previous.Claim.ExpectedLastHeartbeat != next.Claim.ExpectedLastHeartbeat {
		return false
	}
	if previous.Workflow.Binding.Provider == "anthropic" {
		calls, prepared := previous.PodToolRecovery[old.UID]
		if !prepared {
			return false
		}
		for _, call := range calls {
			if !call.Confirmed {
				return false
			}
		}
	}
	return true
}

func preservesPauseStage(previous, next task.Record) bool {
	if previous.PauseStage == "" && next.PauseStage == "" {
		return next.PauseRevision == 0
	}
	if !next.StopRequested || next.Workflow.InspectionRetention || !task.UsesSandbox(next.Workflow.Binding) {
		return false
	}
	if previous.PauseStage == "" {
		return next.PauseStage == task.PauseStopping && next.PauseRevision > 0 &&
			!previous.StopRequested && next.State == task.Stopping
	}
	if next.PauseRevision != previous.PauseRevision {
		return false
	}
	switch previous.PauseStage {
	case task.PauseStopping:
		return next.PauseStage == task.PauseStopping ||
			next.PauseStage == task.PauseVerifying && next.State == task.Stopping
	case task.PauseVerifying:
		return next.PauseStage == task.PauseVerifying ||
			next.PauseStage == task.PauseDeleting && next.State == task.Stopping ||
			next.PauseStage == task.PauseRetained && next.State == task.Closed &&
				next.Reason == task.PauseWorkspaceRetainedReason && next.Claim.Secret == previous.Claim.Secret
	case task.PauseDeleting, task.PauseRetained:
		return next.PauseStage == previous.PauseStage
	default:
		return false
	}
}
