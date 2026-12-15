package anthropic

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

type workResource struct {
	ID              string `json:"id"`
	Type            string `json:"type"`
	EnvironmentID   string `json:"environment_id"`
	State           string `json:"state"`
	Secret          string `json:"secret"`
	AcknowledgedAt  string `json:"acknowledged_at"`
	LatestHeartbeat string `json:"latest_heartbeat_at"`
	Data            struct {
		Type string `json:"type"`
		ID   string `json:"id"`
	} `json:"data"`
}

var _ task.ClaimObserver = (*Client)(nil)
var _ task.RetiredClaimPolicy = (*Client)(nil)
var _ task.RetiredClaimInspector = (*Client)(nil)

// KnownRetiredClaim recognizes only a fully received stopped item explicitly
// configured by the operator. The list is frozen into this binding's runtime
// scope; it cannot be expanded by a model or changed for accepted work.
func (c *Client) KnownRetiredClaim(binding task.Binding, observation task.PollObservation) bool {
	if c.ValidateBinding(binding) != nil || !task.IsSelfHosted(binding) || !observation.Received ||
		observation.HTTPStatus != http.StatusOK || observation.State != "stopped" ||
		observation.Failure != "unexpected_state" || observation.EnvironmentID != binding.EnvironmentID {
		return false
	}
	retired, exists := c.retiredWork[binding.EnvironmentID+"\x00"+observation.WorkID]
	return exists && retired.SessionID == observation.SessionID
}

// VerifyRetiredClaim performs only reads: exact work identity must be stopped and
// its native session must return 404. This proves neither ownership nor permission
// to retry a poll: the caller must separately prove retirement authority and
// persist a disposition for its fully received original poll outcome.
func (c *Client) VerifyRetiredClaim(ctx context.Context, binding task.Binding, claim task.Claim) (bool, error) {
	if err := c.ValidateBinding(binding); err != nil {
		return false, err
	}
	if !task.IsSelfHosted(binding) {
		return false, task.ErrInvalid
	}
	work, err := c.getWork(ctx, binding.EnvironmentID, claim)
	if err != nil {
		return false, err
	}
	if work.State != "stopped" {
		return false, nil
	}
	var session sessionResource
	err = c.request(ctx, "inspect retired session", http.MethodGet, sessionsPath+"/"+claim.SessionID, nil, nil, &session, "")
	if errors.Is(err, task.ErrNotFound) {
		return true, nil
	}
	return false, err
}

func timestampPresent(value string) bool {
	parsed, err := time.Parse(time.RFC3339Nano, value)
	return err == nil && !parsed.IsZero()
}

func workPath(environmentID string) string {
	return "/v1/environments/" + environmentID + "/work"
}

// FindClaim inspects existing queue records for cleanup of an already-owned
// session. It never polls, acknowledges, launches, or returns a work secret.
// Absence is not permission to repeat a claim or create another provider session.
func (c *Client) FindClaim(ctx context.Context, binding task.Binding, sessionID string) (task.Claim, bool, error) {
	if err := c.ValidateBinding(binding); err != nil {
		return task.Claim{}, false, err
	}
	if !task.IsSelfHosted(binding) || !nativeID.MatchString(sessionID) {
		return task.Claim{}, false, task.ErrInvalid
	}
	query := url.Values{"limit": {"100"}}
	path := workPath(binding.EnvironmentID)
	ctx = c.historyContext(ctx, task.HistoryRequest(ctx), "find-claim", sessionID)
	scan := task.HistoryScanForQuery(ctx, path, query.Encode())
	seenPages := make(map[string]bool)
	seenWork := make(map[string]bool)
	var found task.Claim
	for {
		var result struct {
			Data     []workResource  `json:"data"`
			NextPage json.RawMessage `json:"next_page"`
		}
		cursor := query.Get("page")
		cached, err := scan.Load(ctx, cursor, &result)
		if err != nil {
			return task.Claim{}, false, err
		}
		if !cached {
			// Unlike exact-work lookup, listing requires the environment credential.
			if err := c.request(ctx, "inspect work for cleanup", http.MethodGet, path, query, nil, &result, binding.EnvironmentID); err != nil {
				return task.Claim{}, false, task.ErrUnknown
			}
			for i := range result.Data {
				result.Data[i].Secret = ""
			}
		}
		if result.Data == nil || len(result.Data) > 100 || len(result.NextPage) == 0 {
			return task.Claim{}, false, task.ErrUnknown
		}
		var next *string
		if json.Unmarshal(result.NextPage, &next) != nil {
			return task.Claim{}, false, task.ErrUnknown
		}
		for _, work := range result.Data {
			if work.Type != "work" || work.EnvironmentID != binding.EnvironmentID || !nativeID.MatchString(work.ID) ||
				work.Data.Type != "session" || !nativeID.MatchString(work.Data.ID) || seenWork[work.ID] {
				return task.Claim{}, false, task.ErrUnknown
			}
			seenWork[work.ID] = true
			if work.Data.ID != sessionID {
				continue
			}
			if found.ID != "" {
				return task.Claim{}, false, task.ErrUnknown
			}
			found = task.Claim{ID: work.ID, SessionID: sessionID}
		}
		if next == nil || *next == "" {
			if found.ID == "" {
				return task.Claim{}, false, scan.Complete(ctx)
			}
			// Confirm the exact discovered identity using the application credential.
			// The per-work secret, if present in either response, is discarded.
			if _, err := c.getWork(ctx, binding.EnvironmentID, found); err != nil {
				return task.Claim{}, false, task.ErrUnknown
			}
			if err := scan.Complete(ctx); err != nil {
				return task.Claim{}, false, err
			}
			return found, true, nil
		}
		if len(*next) > 4096 || seenPages[*next] {
			return task.Claim{}, false, task.ErrUnknown
		}
		if !cached {
			if err := scan.Save(ctx, cursor, result); err != nil {
				return task.Claim{}, false, err
			}
		}
		seenPages[*next] = true
		query.Set("page", *next)
	}
}

// Claim polls once. The task controller stores the item before acknowledging it.
func (c *Client) Claim(ctx context.Context, binding task.Binding) (task.Claim, bool, error) {
	claim, found, _, err := c.ObserveClaim(ctx, binding)
	if err != nil {
		return task.Claim{}, false, err
	}
	return claim, found, nil
}

// ObserveClaim polls once and preserves a safe description of a received work
// item even when it cannot be launched. This observation never contains a secret
// and never authorizes another poll after uncertainty. A definitive empty queue
// returns an explicit empty observation for the caller's durable poll history.
func (c *Client) ObserveClaim(ctx context.Context, binding task.Binding) (task.Claim, bool, task.PollObservation, error) {
	if err := c.ValidateBinding(binding); err != nil {
		return task.Claim{}, false, task.PollObservation{Failure: "invalid_binding"}, err
	}
	if !task.IsSelfHosted(binding) {
		return task.Claim{}, false, task.PollObservation{Failure: "unsupported_mode"}, fmt.Errorf("%w: hosted anthropic sessions have no work queue", task.ErrInvalid)
	}
	var work *workResource
	var status int
	// Avoid immediately reclaiming the same unacknowledged terminal delivery.
	// This parameter does not authorize retry after an uncertain poll outcome.
	query := url.Values{"reclaim_older_than_ms": {"60000"}}
	if err := c.requestWithStatus(ctx, "poll work", http.MethodGet, workPath(binding.EnvironmentID)+"/poll", query, nil, &work, binding.EnvironmentID, &status); err != nil {
		failure := "transport_error"
		if status >= 200 && status < 300 {
			failure = "invalid_response"
		} else if status != 0 {
			failure = "http_error"
		}
		return task.Claim{}, false, task.PollObservation{HTTPStatus: status, Failure: failure}, err
	}
	if work == nil {
		return task.Claim{}, false, task.PollObservation{Received: true, HTTPStatus: status, Failure: "empty"}, nil
	}
	observation := pollObservation(*work, status)
	claim := task.Claim{ID: observation.WorkID, SessionID: observation.SessionID}
	if work.Type != "work" || work.EnvironmentID != binding.EnvironmentID || work.Data.Type != "session" ||
		!nativeID.MatchString(work.Data.ID) || !nativeID.MatchString(work.ID) {
		observation.Failure = "invalid_identity"
		return claim, true, observation, fmt.Errorf("%w: anthropic poll returned unexpected work identity", task.ErrUnknown)
	}
	if work.State != "starting" && work.State != "queued" {
		observation.Failure = "unexpected_state"
		return claim, true, observation, fmt.Errorf("%w: anthropic poll returned unexpected work state", task.ErrUnknown)
	}
	if work.AcknowledgedAt != "" {
		observation.Failure = "already_acknowledged"
		return claim, true, observation, fmt.Errorf("%w: anthropic poll returned acknowledged work", task.ErrUnknown)
	}
	claim.Secret = work.Secret
	if claim.Secret == "" {
		observation.Failure = "missing_secret"
	}
	return claim, true, observation, nil
}

func pollObservation(work workResource, status int) task.PollObservation {
	observation := task.PollObservation{Received: true, HTTPStatus: status,
		Acknowledged: work.AcknowledgedAt != "", SecretPresent: work.Secret != ""}
	if work.Type == "work" && nativeID.MatchString(work.ID) {
		observation.WorkID = work.ID
	}
	if work.Data.Type == "session" && nativeID.MatchString(work.Data.ID) {
		observation.SessionID = work.Data.ID
	}
	if nativeID.MatchString(work.EnvironmentID) {
		observation.EnvironmentID = work.EnvironmentID
	}
	switch work.State {
	case "queued", "starting", "active", "stopping", "stopped":
		observation.State = work.State
	}
	return observation
}

func (c *Client) getWork(ctx context.Context, environmentID string, claim task.Claim) (workResource, error) {
	if !nativeID.MatchString(claim.ID) || !nativeID.MatchString(claim.SessionID) {
		return workResource{}, fmt.Errorf("%w: invalid anthropic work identity", task.ErrInvalid)
	}
	var work workResource
	if err := c.request(ctx, "get work", http.MethodGet, workPath(environmentID)+"/"+claim.ID, nil, nil, &work, ""); err != nil {
		return workResource{}, err
	}
	if work.Type != "work" || work.EnvironmentID != environmentID || work.ID != claim.ID ||
		work.Data.Type != "session" || work.Data.ID != claim.SessionID {
		return workResource{}, fmt.Errorf("%w: anthropic work response did not verify ownership", task.ErrUnknown)
	}
	return work, nil
}

// Acknowledge prepares the stored claim for the worker process. The worker owns
// the first heartbeat and every subsequent lease extension.
func (c *Client) Acknowledge(ctx context.Context, binding task.Binding, claim task.Claim) error {
	if err := c.ValidateBinding(binding); err != nil {
		return err
	}
	if !task.IsSelfHosted(binding) {
		return fmt.Errorf("%w: hosted anthropic sessions have no work queue", task.ErrInvalid)
	}
	work, err := c.getWork(ctx, binding.EnvironmentID, claim)
	if errors.Is(err, task.ErrNotFound) {
		return fmt.Errorf("%w: anthropic work disappeared before handoff", task.ErrUnknown)
	}
	if err != nil {
		return err
	}
	switch work.State {
	case "stopping", "stopped":
		return fmt.Errorf("%w: anthropic work stopped before handoff", task.ErrUnknown)
	case "queued", "starting", "active":
	default:
		return fmt.Errorf("%w: unrecognized anthropic work state", task.ErrUnknown)
	}
	if (work.State == "starting" || work.State == "active") && timestampPresent(work.AcknowledgedAt) {
		return nil
	}
	if work.State == "active" || work.AcknowledgedAt != "" {
		return fmt.Errorf("%w: inconsistent anthropic acknowledgement evidence", task.ErrUnknown)
	}
	ackErr := c.request(ctx, "acknowledge work", http.MethodPost, workPath(binding.EnvironmentID)+"/"+claim.ID+"/ack", nil, nil, nil, binding.EnvironmentID)
	work, verifyErr := c.getWork(ctx, binding.EnvironmentID, claim)
	if verifyErr == nil && timestampPresent(work.AcknowledgedAt) && (work.State == "starting" || work.State == "active") {
		return nil
	}
	if ackErr != nil && !errors.Is(ackErr, task.ErrUnknown) {
		return ackErr
	}
	return fmt.Errorf("%w: anthropic work acknowledgement could not be verified", task.ErrUnknown)
}

// StopWork verifies that the claimed work has stopped or is absent.
func (c *Client) StopWork(ctx context.Context, binding task.Binding, claim task.Claim) error {
	if err := c.ValidateBinding(binding); err != nil {
		return err
	}
	if !task.IsSelfHosted(binding) {
		return fmt.Errorf("%w: hosted anthropic sessions have no work queue", task.ErrInvalid)
	}
	work, err := c.getWork(ctx, binding.EnvironmentID, claim)
	if errors.Is(err, task.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	switch work.State {
	case "stopped":
		return nil
	case "queued", "starting", "active", "stopping":
		// Explicit cleanup escalates an earlier graceful stop when its worker died.
	default:
		return fmt.Errorf("%w: unrecognized anthropic work state", task.ErrUnknown)
	}

	body := struct {
		Force bool `json:"force"`
	}{Force: true}
	stopErr := c.request(ctx, "stop work", http.MethodPost, workPath(binding.EnvironmentID)+"/"+claim.ID+"/stop", nil, body, nil, binding.EnvironmentID)
	work, verifyErr := c.getWork(ctx, binding.EnvironmentID, claim)
	if errors.Is(verifyErr, task.ErrNotFound) || (verifyErr == nil && work.State == "stopped") {
		return nil
	}
	if verifyErr == nil && work.State == "stopping" {
		return fmt.Errorf("%w: awaiting anthropic work stop", task.ErrUnavailable)
	}
	if stopErr != nil {
		return stopErr
	}
	return fmt.Errorf("%w: anthropic work stop could not be verified", task.ErrUnknown)
}
