package temporalstate

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

// QueueRetirement records the scope and native identity of a settled released owner.
// It contains neither native claim secrets nor provider credentials.
type QueueRetirement struct {
	Namespace       string `json:"namespace"`
	ParentID        string `json:"parent_id"`
	ExecutionID     string `json:"execution_id"`
	WorkID          string `json:"work_id"`
	SessionID       string `json:"session_id"`
	AuthorityDigest string `json:"authority_digest"`
}

// RetirementLookup identifies the exact stale poll and its current queue owner.
type RetirementLookup struct {
	QueueID string `json:"queue_id"`
	QueueRetirement
}

// RetirementCheckActivity supplies the task workflow's queue-owned authorization.
const RetirementCheckActivity = "orchestrator.verify-cross-task-retirement.v1"

const retirementQuery = "retirement"

var _ task.CrossTaskRetiredClaimOwner = (*Client)(nil)

func nativeQueueAuthorityDigest(binding task.Binding) string {
	if binding.Provider != "anthropic" || !task.IsSelfHosted(binding) ||
		binding.Account == "" || binding.EnvironmentID == "" ||
		!validSHA256(binding.RuntimeScope) || !validSHA256(binding.QueueScope) {
		return ""
	}
	// The provider scopes already bind queue and credential authority. Agent
	// recipes and compute configuration do not change who owns that queue.
	identity := [...]string{
		"anthropic-queue-retirement-v1", binding.Provider, binding.Mode, binding.Account,
		binding.RuntimeScope, binding.QueueScope, binding.EnvironmentID,
	}
	encoded, _ := json.Marshal(identity)
	digest := sha256.Sum256(encoded)
	return hex.EncodeToString(digest[:])
}

func validSHA256(value string) bool {
	if len(value) != hex.EncodedLen(sha256.Size) {
		return false
	}
	var decoded [sha256.Size]byte
	_, err := hex.Decode(decoded[:], []byte(value))
	return err == nil
}

func queueRetirement(r task.Record) *QueueRetirement {
	nativeRetained := r.ResourcesRetained && (r.PauseStage != task.PauseRetained || r.Workflow.InspectionRetention)
	if r.State != task.Closed || nativeRetained || r.ExecutionBackend != "temporal" ||
		r.Namespace == "" || r.ParentID == "" || r.ID == "" || r.Claim.ID == "" ||
		r.SessionID == "" || r.Claim.SessionID != r.SessionID || queueHeld(r) {
		return nil
	}
	acknowledgedLegacy := r.ClaimObservation == nil && r.ClaimAcknowledged
	if !task.ReceivedOwnedClaim(r) && !acknowledgedLegacy {
		return nil
	}
	authority := nativeQueueAuthorityDigest(r.Workflow.Binding)
	if authority == "" {
		return nil
	}
	return &QueueRetirement{
		Namespace: r.Namespace, ParentID: r.ParentID, ExecutionID: r.ID,
		WorkID: r.Claim.ID, SessionID: r.SessionID, AuthorityDigest: authority,
	}
}

func retirementLookup(record task.Record, observation task.PollObservation) (RetirementLookup, bool) {
	classified := observation
	classified.Disposition = task.CrossTaskRetiredDisposition
	if observation.Disposition != "" || !classified.ConfirmsRetiredWork() || record.StopRequested ||
		record.State == task.Closed || !record.ClaimAttempted || record.Claim != (task.Claim{}) ||
		record.ExecutionBackend != "temporal" || record.Namespace == "" || record.ParentID == "" ||
		record.WorkItemID == "" || record.ID == "" || record.SessionID == "" ||
		record.SessionID == observation.SessionID || observation.EnvironmentID != record.Workflow.Binding.EnvironmentID {
		return RetirementLookup{}, false
	}
	authority := nativeQueueAuthorityDigest(record.Workflow.Binding)
	if authority == "" {
		return RetirementLookup{}, false
	}
	return RetirementLookup{QueueID: queueID(record), QueueRetirement: QueueRetirement{
		Namespace: record.Namespace, ParentID: record.ParentID, ExecutionID: record.ID,
		WorkID: observation.WorkID, SessionID: observation.SessionID, AuthorityDigest: authority,
	}}, true
}

func (r QueueRetirement) owner() string {
	return r.Namespace + "/" + r.ExecutionID
}

func (r QueueRetirement) key() string {
	encoded, _ := json.Marshal([4]string{r.Namespace, r.AuthorityDigest, r.WorkID, r.SessionID})
	digest := sha256.Sum256(encoded)
	return hex.EncodeToString(digest[:])
}

func (r QueueRetirement) valid() bool {
	return r.Namespace != "" && r.ParentID != "" && r.ExecutionID != "" &&
		r.WorkID != "" && r.SessionID != "" && validSHA256(r.AuthorityDigest)
}

// CrossTaskRetiredClaimOwner performs the optional read-only engine preflight.
func (s *Client) CrossTaskRetiredClaimOwner(ctx context.Context, record task.Record, observation task.PollObservation) (bool, error) {
	lookup, ok := retirementLookup(record, observation)
	if !ok {
		return false, nil
	}
	return s.VerifyQueueRetirement(ctx, lookup)
}

// VerifyQueueRetirement reads ownership from the durable queue without changing it.
func (s *Client) VerifyQueueRetirement(ctx context.Context, lookup RetirementLookup) (bool, error) {
	if lookup.Namespace != s.config.Namespace || lookup.QueueID == "" || !lookup.valid() {
		return false, nil
	}
	result, err := s.client.QueryWorkflow(ctx, lookup.QueueID, "", retirementQuery, lookup.QueueRetirement)
	if err != nil {
		return false, classify(err)
	}
	var found bool
	if err := result.Get(&found); err != nil {
		return false, task.ErrUnavailable
	}
	return found, nil
}

// crossTaskRetirement derives proof inputs from the persisted poll, never from
// a submitted replacement identity. The normal save rechecks the fence after
// the local activity yields.
func (s *State) crossTaskRetirement(req Request, now time.Time) (RetirementLookup, bool) {
	if req.Kind != "execution" || req.Execution == nil {
		return RetirementLookup{}, false
	}
	next := *req.Execution
	old, found := s.Executions[next.ID]
	if !found || old.Revision != req.Revision ||
		(!s.fenced(old.ID, req.Owner, now) && !s.fenced(s.Graph.ID, req.Owner, now)) ||
		!s.allowed(old, now) || old.ClaimObservation == nil || !preservesClaimEvidence(old, next) ||
		len(next.ClaimPollHistory) != len(old.ClaimPollHistory)+1 ||
		next.ClaimPollHistory[len(old.ClaimPollHistory)].Disposition != task.CrossTaskRetiredDisposition {
		return RetirementLookup{}, false
	}
	return retirementLookup(old, *old.ClaimObservation)
}
