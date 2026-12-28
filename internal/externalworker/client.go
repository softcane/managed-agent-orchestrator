// Package externalworker implements the customer-managed OpenAI executor handoff.
package externalworker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"path"
	"regexp"
	"strings"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
	kjson "sigs.k8s.io/json"
)

const maxReceiptBytes = 8 << 10

var (
	identifier = regexp.MustCompile(`^[A-Za-z0-9_-]{1,256}$`)
	account    = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)
	errAbsent  = errors.New("worker attempt absent")
	errPending = errors.New("worker attempt pending")
)

var _ task.ExternalWorker = (*Client)(nil)

// Client uses the configured endpoint as the trust boundary for worker receipts.
type Client struct {
	baseURL *url.URL
	client  *http.Client
	scope   string
}

type execution struct {
	Namespace    string    `json:"namespace"`
	TaskID       string    `json:"task_id"`
	AssignmentID string    `json:"assignment_id"`
	ExecutionID  string    `json:"execution_id"`
	Attempt      int64     `json:"attempt"`
	Provider     string    `json:"provider"`
	Account      string    `json:"account"`
	Deadline     time.Time `json:"deadline"`
}

type session struct {
	SessionID     string `json:"session_id"`
	EnvironmentID string `json:"environment_id"`
}

type handoff struct {
	Execution execution `json:"execution"`
	Runtime   session   `json:"runtime"`
}

type stopRequest struct {
	Execution        execution `json:"execution"`
	ExpectedWorkerID string    `json:"expected_worker_id,omitempty"`
	MinimumSequence  int64     `json:"minimum_sequence,omitempty"`
}

type receipt struct {
	Execution execution `json:"execution"`
	Runtime   *session  `json:"runtime,omitempty"`
	WorkerID  string    `json:"worker_id"`
	Sequence  int64     `json:"sequence"`
	State     string    `json:"state"`
}

// New configures a trusted TLS endpoint or a literal loopback simulator.
func New(endpoint string) (*Client, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Opaque != "" ||
		u.ForceQuery || u.RawQuery != "" || strings.Contains(endpoint, "#") ||
		u.EscapedPath() != u.Path {
		return nil, task.ErrInvalid
	}
	if u.Scheme != "https" {
		ip, err := netip.ParseAddr(u.Hostname())
		if u.Scheme != "http" || err != nil || !ip.IsLoopback() || ip.Zone() != "" {
			return nil, task.ErrInvalid
		}
	}
	u.Path = strings.TrimSuffix(u.Path, "/")
	if u.Path != "" && path.Clean(u.Path) != u.Path {
		return nil, task.ErrInvalid
	}
	u.Host = strings.ToLower(u.Host)
	sum := sha256.Sum256([]byte(u.String()))
	return &Client{
		baseURL: u,
		scope:   "external-worker-v1-" + hex.EncodeToString(sum[:]),
		client: &http.Client{
			Timeout: 5 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

// Scope identifies the endpoint pinned at admission.
func (c *Client) Scope() string { return c.scope }

// Ensure reads or starts one exact executor. Replay reads an acknowledged owner.
func (c *Client) Ensure(ctx context.Context, r task.Record) (task.WorkerReceipt, error) {
	exec, err := c.execution(r)
	if err != nil {
		return task.WorkerReceipt{}, err
	}
	if !identifier.MatchString(r.SessionID) || !identifier.MatchString(r.RuntimeEnvironmentID) {
		return task.WorkerReceipt{}, task.ErrConflict
	}
	endpoint := c.baseURL.JoinPath("v1", "attempts", exec.Namespace, exec.ExecutionID)
	current, err := c.request(ctx, http.MethodGet, endpoint, nil)
	if err == nil {
		return current.verify(r, exec, r.Worker)
	}
	if r.Worker != (task.WorkerReceipt{}) && (err == errAbsent || err == errPending) {
		return task.WorkerReceipt{}, task.ErrUnknown
	}
	if err != errAbsent {
		return task.WorkerReceipt{}, observationError(err)
	}

	start := handoff{
		Execution: exec,
		Runtime: session{
			SessionID:     r.SessionID,
			EnvironmentID: r.RuntimeEnvironmentID,
		},
	}
	current, err = c.request(ctx, http.MethodPut, endpoint, start)
	if err == errPending {
		return task.WorkerReceipt{}, task.ErrUnavailable
	}
	if err != nil && err != task.ErrUnavailable {
		return task.WorkerReceipt{}, observationError(err)
	}
	var observed task.WorkerReceipt
	if err == nil {
		observed, err = current.verify(r, exec, r.Worker)
		if err != nil || observed.State == "running" {
			return observed, err
		}
	}
	readback, err := c.request(ctx, http.MethodGet, endpoint, nil)
	if err == errAbsent && observed == (task.WorkerReceipt{}) {
		// A later call can safely submit the identical start when no receipt is visible.
		return task.WorkerReceipt{}, task.ErrUnavailable
	}
	if err != nil {
		return task.WorkerReceipt{}, observationError(err)
	}
	if observed.State == "stopped" && !sameSession(current.Runtime, readback.Runtime) {
		return task.WorkerReceipt{}, task.ErrConflict
	}
	return readback.verify(r, exec, observed)
}

// Stop installs a permanent stop fence and independently checks the exact receipt.
func (c *Client) Stop(ctx context.Context, r task.Record) (task.WorkerReceipt, error) {
	exec, err := c.execution(r)
	if err != nil {
		return task.WorkerReceipt{}, err
	}
	endpoint := c.baseURL.JoinPath("v1", "attempts", exec.Namespace, exec.ExecutionID)
	stop := stopRequest{
		Execution:        exec,
		ExpectedWorkerID: r.Worker.WorkerID,
		MinimumSequence:  r.Worker.Sequence,
	}
	current, mutationErr := c.request(ctx, http.MethodPut, endpoint.JoinPath("stop"), stop)
	if mutationErr != nil && mutationErr != errPending && mutationErr != task.ErrUnavailable {
		return task.WorkerReceipt{}, observationError(mutationErr)
	}
	observed := r.Worker
	if mutationErr == nil {
		observed, err = current.verify(r, exec, observed)
		if err != nil {
			return task.WorkerReceipt{}, err
		}
	}
	readback, err := c.request(ctx, http.MethodGet, endpoint, nil)
	if err == errPending && mutationErr == errPending && r.Worker == (task.WorkerReceipt{}) {
		return task.WorkerReceipt{}, task.ErrUnavailable
	}
	if err != nil {
		if err == task.ErrConflict {
			return task.WorkerReceipt{}, err
		}
		return task.WorkerReceipt{}, task.ErrUnknown
	}
	if mutationErr == nil && !sameSession(current.Runtime, readback.Runtime) {
		return task.WorkerReceipt{}, task.ErrConflict
	}
	confirmed, err := readback.verify(r, exec, observed)
	if err != nil || confirmed.State == "stopped" {
		return confirmed, err
	}
	if mutationErr == task.ErrUnavailable {
		return task.WorkerReceipt{}, task.ErrUnknown
	}
	return task.WorkerReceipt{}, task.ErrUnavailable
}

func (c *Client) execution(r task.Record) (execution, error) {
	binding := r.Workflow.Binding
	if binding.Mode != task.CustomerManaged || binding.Provider != "openai" {
		return execution{}, task.ErrInvalid
	}
	if binding.WorkerScope != c.Scope() || r.Attempt < 1 || r.Deadline.IsZero() || !identifier.MatchString(r.ID) ||
		!identifier.MatchString(r.Namespace) || !identifier.MatchString(r.ParentID) ||
		!identifier.MatchString(r.WorkItemID) || !account.MatchString(binding.Account) {
		return execution{}, task.ErrConflict
	}
	if r.Worker != (task.WorkerReceipt{}) && (!identifier.MatchString(r.Worker.WorkerID) ||
		!task.ValidWorkerTransition(task.WorkerReceipt{}, r.Worker)) {
		return execution{}, task.ErrConflict
	}
	return execution{
		Namespace:    r.Namespace,
		TaskID:       r.ParentID,
		AssignmentID: r.WorkItemID,
		ExecutionID:  r.ID,
		Attempt:      r.Attempt,
		Provider:     binding.Provider,
		Account:      binding.Account,
		Deadline:     r.Deadline.UTC(),
	}, nil
}

func (r receipt) verify(record task.Record, expected execution, previous task.WorkerReceipt) (task.WorkerReceipt, error) {
	next := task.WorkerReceipt{WorkerID: r.WorkerID, Sequence: r.Sequence, State: r.State}
	r.Execution.Deadline = r.Execution.Deadline.UTC()
	if r.Execution != expected || !identifier.MatchString(r.WorkerID) ||
		!task.ValidWorkerTransition(previous, next) {
		return task.WorkerReceipt{}, task.ErrConflict
	}
	if r.Runtime == nil {
		if r.State != "stopped" || record.Worker.State == "running" {
			return task.WorkerReceipt{}, task.ErrConflict
		}
	} else if !identifier.MatchString(r.Runtime.SessionID) || !identifier.MatchString(r.Runtime.EnvironmentID) ||
		r.Runtime.SessionID != record.SessionID || r.Runtime.EnvironmentID != record.RuntimeEnvironmentID {
		return task.WorkerReceipt{}, task.ErrConflict
	}
	return next, nil
}

func sameSession(first, second *session) bool {
	if first == nil || second == nil {
		return first == second
	}
	return *first == *second
}

func observationError(err error) error {
	switch err {
	case errAbsent:
		return task.ErrUnknown
	case errPending:
		return task.ErrUnavailable
	default:
		return err
	}
}

func (c *Client) request(ctx context.Context, method string, endpoint *url.URL, body any) (receipt, error) {
	var encoded []byte
	if body != nil {
		var err error
		encoded, err = json.Marshal(body)
		if err != nil {
			return receipt{}, task.ErrInvalid
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint.String(), bytes.NewReader(encoded))
	if err != nil {
		return receipt{}, task.ErrInvalid
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Cache-Control", "no-cache, no-store")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := c.client.Do(req)
	if err != nil {
		return receipt{}, task.ErrUnavailable
	}
	defer func() { _ = res.Body.Close() }()
	switch status := res.StatusCode; {
	case status == http.StatusNotFound && method == http.MethodGet:
		return receipt{}, errAbsent
	case status == http.StatusAccepted:
		return receipt{}, errPending
	case status == http.StatusConflict:
		return receipt{}, task.ErrConflict
	case status == http.StatusTooManyRequests || status >= 500:
		return receipt{}, task.ErrUnavailable
	case status != http.StatusOK && (status != http.StatusCreated || method != http.MethodPut):
		return receipt{}, task.ErrUnknown
	}
	raw, err := io.ReadAll(io.LimitReader(res.Body, maxReceiptBytes+1))
	if err != nil {
		return receipt{}, task.ErrUnavailable
	}
	if len(raw) > maxReceiptBytes {
		return receipt{}, task.ErrUnknown
	}
	var observed receipt
	issues, err := kjson.UnmarshalStrict(raw, &observed)
	if err != nil || len(issues) != 0 {
		return receipt{}, task.ErrUnknown
	}
	return observed, nil
}
