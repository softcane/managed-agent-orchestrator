package temporalstate

import (
	"reflect"
	"slices"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
)

func preservesWorkflowGraph(previous, next workflow.Record) bool {
	if !preservesEntries(previous.Members, next.Members, func(member workflow.Member) string { return member.ID }, preservesMember) ||
		!preservesEntries(previous.Results, next.Results, func(ref workflow.ResultRef) string { return ref.ID }, sameResultRef) ||
		!preservesEntries(previous.Actions, next.Actions, func(action workflow.Action) string { return action.ID }, preservesAction) ||
		!preservesEntries(previous.Deliveries, next.Deliveries, func(delivery workflow.Delivery) string { return delivery.ID }, preservesDelivery) ||
		!preservesEntries(previous.Messages, next.Messages, func(message workflow.CallerMessage) string { return message.Key }, sameCallerMessage) {
		return false
	}
	if !validReplyDispatches(previous, next) || !validMessageDispatches(previous, next) || !advancesMemberResults(previous, next) {
		return false
	}
	if !preservesTransportRetirement(previous, next) {
		return false
	}
	if next.LatestResultID == "" {
		return true
	}
	return slices.ContainsFunc(next.Results, func(ref workflow.ResultRef) bool { return ref.ID == next.LatestResultID })
}

func preservesTransportRetirement(previous, next workflow.Record) bool {
	replaced := make(map[string]string)
	for i, before := range previous.Members {
		if i < len(next.Members) && before.ExecutionID != next.Members[i].ExecutionID && before.State == task.Closed {
			replaced[before.ID] = before.ExecutionID
		}
	}
	for i, before := range previous.Actions {
		after := next.Actions[i]
		if !before.Retired && after.Retired {
			closedWithResult := false
			for _, m := range next.Members {
				if m.ID == before.MemberID && m.ExecutionID == before.ExecutionID && m.State == task.Closed && m.ResultID != "" {
					closedWithResult = true
				}
			}
			if before.ExecutionID == "" || (replaced[before.MemberID] != before.ExecutionID && !closedWithResult) || before.ReplyConfirmed {
				return false
			}
		}
	}
	replacementDeliveries := make(map[string]workflow.Delivery)
	for _, delivery := range next.Deliveries[len(previous.Deliveries):] {
		replacementDeliveries[delivery.ID] = delivery
	}
	for i, before := range previous.Deliveries {
		after := next.Deliveries[i]
		if before.SupersededBy != "" || after.SupersededBy == "" {
			continue
		}
		if replaced[before.RecipientID] == "" {
			return false
		}
		replacement, found := replacementDeliveries[after.SupersededBy]
		if !found || replacement.RecipientID != before.RecipientID || replacement.SenderID != before.SenderID ||
			replacement.RequiresResponse != before.RequiresResponse {
			return false
		}
		if task.UsesTaskDeadline(next.Workflow.ContractVersion) {
			origin := before.OriginDeliveryID
			if origin == "" {
				origin = before.ID
			}
			if replacement.OriginDeliveryID != origin {
				return false
			}
			delete(replacementDeliveries, replacement.ID)
		}
	}
	for _, delivery := range replacementDeliveries {
		if delivery.OriginDeliveryID != "" {
			return false
		}
	}
	return true
}

func preservesEntries[T any](previous, next []T, id func(T) string, preserves func(T, T) bool) bool {
	if len(next) < len(previous) {
		return false
	}
	seen := make(map[string]struct{}, len(next))
	for i, after := range next {
		key := id(after)
		if _, duplicate := seen[key]; key == "" || duplicate {
			return false
		}
		seen[key] = struct{}{}
		if i < len(previous) && !preserves(previous[i], after) {
			return false
		}
	}
	return true
}

func preservesMember(previous, next workflow.Member) bool {
	logicalIdentity := previous.ID == next.ID && previous.Role == next.Role &&
		previous.ParentMemberID == next.ParentMemberID && previous.WorkKey == next.WorkKey &&
		previous.Text == next.Text && previous.Depth == next.Depth &&
		previous.CreatedAt.Equal(next.CreatedAt) && slices.Equal(previous.Dependencies, next.Dependencies) &&
		sameWorkflow(previous.Workflow, next.Workflow)
	if !logicalIdentity {
		return false
	}
	if previous.ExecutionID != next.ExecutionID || previous.Attempt != next.Attempt {
		return preservesReplacement(previous, next)
	}
	return sameExecutionRefs(previous.PriorExecutions, next.PriorExecutions) && previous.Continuation == next.Continuation &&
		preservesProjectedPoll(previous, next) &&
		(previous.CreateFailure == nil || reflect.DeepEqual(previous.CreateFailure, next.CreateFailure)) &&
		(previous.RecoveryCause == "" || previous.RecoveryCause == next.RecoveryCause) &&
		(!previous.WaitingForAnswer || next.WaitingForAnswer) &&
		(!previous.Materialized || next.Materialized) &&
		(!previous.StopRequested || next.StopRequested) &&
		(previous.State != task.Closed || next.State == task.Closed) &&
		(previous.SessionID == "" || previous.SessionID == next.SessionID) &&
		(previous.RuntimeEnvironmentID == "" || previous.RuntimeEnvironmentID == next.RuntimeEnvironmentID) &&
		(previous.SandboxName == "" || previous.SandboxName == next.SandboxName) &&
		preservesMemberResult(previous, next)
}

func preservesReplacement(previous, next workflow.Member) bool {
	if previous.ExecutionID == "" || previous.Attempt < 1 || previous.State != task.Closed ||
		!previous.StopRequested || next.Attempt != previous.Attempt+1 || next.ExecutionID == "" ||
		next.ExecutionID == previous.ExecutionID || next.State != task.Accepted || next.StopRequested ||
		next.ResourcesRetained || next.Materialized || next.SessionID != "" || next.RuntimeEnvironmentID != "" || next.SandboxName != "" ||
		next.ClaimObservation != nil || len(next.ClaimPollHistory) != 0 || next.RecoveryCause != "" || next.CreateFailure != nil ||
		previous.ResultID != next.ResultID || previous.Outcome != next.Outcome ||
		len(next.PriorExecutions) != len(previous.PriorExecutions)+1 ||
		!sameExecutionRefs(previous.PriorExecutions, next.PriorExecutions[:len(previous.PriorExecutions)]) {
		return false
	}
	for _, old := range previous.PriorExecutions {
		if old.ID == next.ExecutionID {
			return false
		}
	}
	return reflect.DeepEqual(next.PriorExecutions[len(previous.PriorExecutions)], workflow.ExecutionRef{
		ID: previous.ExecutionID, Attempt: previous.Attempt, ResourcesRetained: previous.ResourcesRetained,
		SessionID: previous.SessionID, SandboxName: previous.SandboxName,
		RecoveryCause: previous.RecoveryCause, ClaimObservation: previous.ClaimObservation, ClaimPollHistory: previous.ClaimPollHistory,
		CreateFailure: previous.CreateFailure,
	})
}

func preservesMemberResult(previous, next workflow.Member) bool {
	if previous.ResultID == "" {
		return true
	}
	if previous.ResultID == next.ResultID {
		return previous.Outcome == next.Outcome
	}
	return next.ResultID != "" && !previous.Workflow.CloseAfterResult &&
		previous.State != task.Closed && !previous.StopRequested
}

func advancesMemberResults(previous, next workflow.Record) bool {
	newRefs := make(map[string]workflow.ResultRef, len(next.Results)-len(previous.Results))
	for _, ref := range next.Results[len(previous.Results):] {
		newRefs[ref.ID] = ref
	}
	for i, member := range next.Members {
		if member.ResultID == "" || i < len(previous.Members) && previous.Members[i].ResultID == member.ResultID {
			continue
		}
		ref, found := newRefs[member.ResultID]
		if !found || ref.MemberID != member.ID || ref.Role != member.Role ||
			ref.WorkKey != member.WorkKey || ref.Outcome != member.Outcome {
			return false
		}
	}
	return true
}

func sameResultRef(previous, next workflow.ResultRef) bool { return previous == next }

func preservesAction(previous, next workflow.Action) bool {
	return previous.ID == next.ID && previous.MemberID == next.MemberID && previous.ExecutionID == next.ExecutionID && previous.Reply == next.Reply &&
		(!previous.Retired || next.Retired) &&
		(!previous.ReplyAttempted || next.ReplyAttempted) && (!previous.ReplyConfirmed || next.ReplyConfirmed)
}

func validReplyDispatches(previous, next workflow.Record) bool {
	for i, action := range next.Actions {
		var before workflow.Action
		if i < len(previous.Actions) {
			before = previous.Actions[i]
		}
		if !task.UsesTaskDeadline(next.Workflow.ContractVersion) {
			if action.ReplyDispatches != 0 || action.ReplyNotDispatched != 0 {
				return false
			}
			continue
		}
		if i >= len(previous.Actions) && (action.ReplyAttempted || action.ReplyDispatches != 0 || action.ReplyNotDispatched != 0) {
			return false
		}
		dispatches := action.ReplyDispatches - before.ReplyDispatches
		proofs := action.ReplyNotDispatched - before.ReplyNotDispatched
		if action.ReplyDispatches < 0 || action.ReplyNotDispatched < 0 || dispatches < 0 || dispatches > 1 || proofs < 0 || proofs > 1 {
			return false
		}
		switch {
		case dispatches == 1:
			// A legacy attempted bit without a numbered proof remains ambiguous.
			if proofs != 0 || !action.ReplyAttempted || before.ReplyConfirmed || action.ReplyConfirmed || before.Retired || action.Retired ||
				(before.ReplyAttempted && (before.ReplyDispatches == 0 || before.ReplyNotDispatched != before.ReplyDispatches)) {
				return false
			}
		case proofs == 1:
			if !before.ReplyAttempted || before.ReplyDispatches <= 0 ||
				action.ReplyNotDispatched != before.ReplyDispatches || before.ReplyNotDispatched != before.ReplyDispatches-1 ||
				before.ReplyConfirmed || action.ReplyConfirmed || before.Retired || action.Retired {
				return false
			}
		case !before.ReplyAttempted && action.ReplyAttempted:
			return false
		}
	}
	return true
}

func validMessageDispatches(previous, next workflow.Record) bool {
	for i, delivery := range next.Deliveries {
		if !task.UsesTaskDeadline(next.Workflow.ContractVersion) {
			if delivery.Dispatches != 0 || delivery.NotDispatched != 0 {
				return false
			}
			continue
		}
		if i >= len(previous.Deliveries) {
			if delivery.Attempted || delivery.Dispatches != 0 || delivery.NotDispatched != 0 {
				return false
			}
			continue
		}
		before := previous.Deliveries[i]
		dispatches := delivery.Dispatches - before.Dispatches
		proofs := delivery.NotDispatched - before.NotDispatched
		if delivery.Dispatches < 0 || delivery.NotDispatched < 0 || dispatches < 0 || dispatches > 1 || proofs < 0 || proofs > 1 {
			return false
		}
		transportRetired := before.Confirmed || delivery.Confirmed || before.SupersededBy != "" || delivery.SupersededBy != ""
		switch {
		case dispatches == 1:
			// A historical attempted bit is not affirmative no-dispatch proof.
			if proofs != 0 || !delivery.Attempted || delivery.RecipientExecutionID == "" || transportRetired ||
				(before.Attempted && (before.Dispatches == 0 || before.NotDispatched != before.Dispatches)) {
				return false
			}
		case proofs == 1:
			if !before.Attempted || before.Dispatches <= 0 ||
				delivery.NotDispatched != before.Dispatches || before.NotDispatched != before.Dispatches-1 || transportRetired {
				return false
			}
		case !before.Attempted && delivery.Attempted:
			return false
		}
	}
	return true
}

func preservesDelivery(previous, next workflow.Delivery) bool {
	return previous.ID == next.ID && previous.SenderID == next.SenderID && previous.RecipientID == next.RecipientID &&
		previous.OriginDeliveryID == next.OriginDeliveryID &&
		(previous.RecipientExecutionID == "" || previous.RecipientExecutionID == next.RecipientExecutionID) &&
		(previous.SupersededBy == "" || previous.SupersededBy == next.SupersededBy) &&
		previous.Message == next.Message && previous.RequiresResponse == next.RequiresResponse &&
		(!previous.Attempted || next.Attempted) && (!previous.Confirmed || next.Confirmed) &&
		(!previous.Responded || next.Responded)
}

func sameCallerMessage(previous, next workflow.CallerMessage) bool {
	return previous.ID == next.ID && previous.Key == next.Key &&
		previous.Digest == next.Digest && previous.CreatedAt.Equal(next.CreatedAt)
}

func sameExecutionRefs(before, after []workflow.ExecutionRef) bool {
	return slices.EqualFunc(before, after, func(a, b workflow.ExecutionRef) bool {
		if !a.ResourcesRetained && b.ResourcesRetained {
			return false
		}
		a.ResourcesRetained = b.ResourcesRetained
		return reflect.DeepEqual(a, b)
	})
}

func preservesProjectedPoll(previous, next workflow.Member) bool {
	if len(next.ClaimPollHistory) < len(previous.ClaimPollHistory) || !task.UsesTaskDeadline(next.Workflow.ContractVersion) && len(next.ClaimPollHistory) > task.MaxClaimPollHistory ||
		!slices.Equal(previous.ClaimPollHistory, next.ClaimPollHistory[:len(previous.ClaimPollHistory)]) {
		return false
	}
	retired := false
	for _, observation := range next.ClaimPollHistory[len(previous.ClaimPollHistory):] {
		if !observation.ConfirmsEmptyQueue() && !observation.ConfirmsRetiredWork() {
			return false
		}
		if previous.ClaimObservation != nil && observation.Retires(*previous.ClaimObservation) {
			retired = true
		}
	}
	return previous.ClaimObservation == nil || reflect.DeepEqual(previous.ClaimObservation, next.ClaimObservation) || retired
}

// Expiry prevents further graph effects and dispatch intent. Observations of
// previously granted operations and projections used by cleanup can still settle.
func newGraphWorkAllowed(previous, next workflow.Record, now time.Time) bool {
	if now.Before(previous.Deadline) && !previous.StopRequested {
		return true
	}
	if len(next.Members) != len(previous.Members) || len(next.Results) != len(previous.Results) ||
		len(next.Actions) != len(previous.Actions) || len(next.Deliveries) != len(previous.Deliveries) ||
		len(next.Messages) != len(previous.Messages) || next.WorkRevision != previous.WorkRevision ||
		next.CompletedRevision != previous.CompletedRevision || next.LatestResultID != previous.LatestResultID {
		return false
	}
	for i, member := range next.Members {
		if member.ExecutionID != previous.Members[i].ExecutionID || member.Attempt != previous.Members[i].Attempt {
			return false
		}
	}
	for i, action := range next.Actions {
		if action.ReplyDispatches > previous.Actions[i].ReplyDispatches ||
			(action.ReplyAttempted && !previous.Actions[i].ReplyAttempted) {
			return false
		}
	}
	for i, delivery := range next.Deliveries {
		if delivery.Dispatches > previous.Deliveries[i].Dispatches ||
			(delivery.Attempted && !previous.Deliveries[i].Attempted) {
			return false
		}
	}
	return true
}
