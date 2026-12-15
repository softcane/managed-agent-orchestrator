// Package openai implements the OpenAI Agents API runtime for orchestration.
package openai

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

const (
	// DefaultBaseURL is the origin for the OpenAI API.
	DefaultBaseURL   = "https://api.openai.com"
	sessionsPath     = "/v1/agents/sessions"
	requestTimeout   = 15 * time.Second
	maxResponseBytes = 8 << 20
)

var nativeID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,256}$`)

// Config supplies one OpenAI account's runtime access.
type Config struct {
	BaseURL        string
	Account        string
	APIKey         string
	OrganizationID string
	ProjectID      string
	HTTPClient     *http.Client
	History        task.HistoryPageStore
}

// Client controls OpenAI hosted and self-hosted agent sessions.
type Client struct {
	baseURL        string
	account        string
	apiKey         string
	organizationID string
	projectID      string
	runtimeScope   string
	httpClient     http.Client
	history        task.HistoryPageStore
}

// New constructs a runtime without contacting OpenAI.
func New(cfg Config) (*Client, error) {
	if cfg.Account == "" || cfg.APIKey == "" || !validHeader(cfg.APIKey) ||
		!validHeader(cfg.OrganizationID) || !validHeader(cfg.ProjectID) {
		return nil, fmt.Errorf("%w: invalid OpenAI account configuration", task.ErrInvalid)
	}
	if cfg.BaseURL == "" {
		cfg.BaseURL = DefaultBaseURL
	}
	base, err := url.Parse(cfg.BaseURL)
	if err != nil || (base.Scheme != "https" && base.Scheme != "http") ||
		base.Hostname() == "" || base.User != nil || base.RawQuery != "" || base.ForceQuery || base.Fragment != "" ||
		(base.Scheme == "http" && !loopbackHost(base.Hostname())) {
		return nil, fmt.Errorf("%w: invalid OpenAI base URL", task.ErrInvalid)
	}
	var client http.Client
	if cfg.HTTPClient != nil {
		client = *cfg.HTTPClient
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	origin := strings.TrimRight(base.String(), "/")
	return &Client{
		baseURL: origin, account: cfg.Account, apiKey: cfg.APIKey, organizationID: cfg.OrganizationID,
		projectID: cfg.ProjectID, runtimeScope: runtimeScope(origin, cfg), httpClient: client, history: cfg.History,
	}, nil
}

func runtimeScope(origin string, cfg Config) string {
	identity := origin + "\x00" + cfg.Account + "\x00" + cfg.OrganizationID + "\x00" + cfg.ProjectID
	if cfg.ProjectID != "" {
		digest := sha256.Sum256([]byte(identity))
		return hex.EncodeToString(digest[:])
	}
	// With no project header the credential determines which project owns
	// the session. A new key must not turn a cross-project 404 into cleanup.
	keyDigest := sha256.Sum256([]byte(cfg.APIKey))
	scopeInput := append([]byte("openai-inferred-project-v2\x00"+identity+"\x00"), keyDigest[:]...)
	scope := sha256.Sum256(scopeInput)
	return "inferred-v2:" + hex.EncodeToString(scope[:])
}

func validHeader(value string) bool {
	for i := range len(value) {
		if value[i] <= ' ' || value[i] == 0x7f {
			return false
		}
	}
	return true
}

func loopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	addr, err := netip.ParseAddr(host)
	return err == nil && addr.Unmap().IsLoopback()
}

// Error never includes original response or request content.
type apiError struct {
	operation string
	status    int
	kind      error
}

func (e *apiError) Error() string {
	return fmt.Sprintf("OpenAI %s (status %d): %s", e.operation, e.status, e.kind)
}

func (e *apiError) Unwrap() error { return e.kind }

func failure(operation string, status int, mutation bool) error {
	kind := task.ErrUnavailable
	switch {
	case status == http.StatusNotFound:
		kind = task.ErrNotFound
	case status == http.StatusBadRequest || status == http.StatusUnprocessableEntity:
		kind = task.ErrInvalid
	case status == http.StatusConflict && !mutation:
		kind = task.ErrConflict
	case mutation && (status == 0 || status == http.StatusConflict || status >= 500 ||
		status == http.StatusRequestTimeout || status >= 300 && status < 400):
		kind = task.ErrUnknown
	}
	return &apiError{operation: operation, status: status, kind: kind}
}

func (c *Client) request(
	ctx context.Context, operation, method, path string, query url.Values,
	body any, key string, output any,
) error {
	var raw []byte
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("%w: encode OpenAI request", task.ErrInvalid)
		}
		raw = data
	}
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	endpoint := c.baseURL + path
	if encoded := query.Encode(); encoded != "" {
		endpoint += "?" + encoded
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, bytes.NewReader(raw))
	if err != nil {
		return fmt.Errorf("%w: build OpenAI request", task.ErrInvalid)
	}
	req.Header.Set("Authorization", "Bearer "+c.apiKey)
	req.Header.Set("OpenAI-Beta", "agents=v1")
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.organizationID != "" {
		req.Header.Set("OpenAI-Organization", c.organizationID)
	}
	if c.projectID != "" {
		req.Header.Set("OpenAI-Project", c.projectID)
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	mutation := method != http.MethodGet
	if mutation {
		// The reconciler owns retries and readback. An idempotency header also
		// marks a request replayable to net/http, so keep a non-rewindable body.
		req.GetBody = nil
		if req.Body == http.NoBody {
			req.Body = io.NopCloser(bytes.NewReader(nil))
		}
	}
	response, err := c.httpClient.Do(req)
	if err != nil {
		return failure(operation, 0, mutation)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return failure(operation, response.StatusCode, mutation)
	}
	if output == nil {
		return nil
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, maxResponseBytes+1))
	if err != nil || len(data) > maxResponseBytes || json.Unmarshal(data, output) != nil {
		return failure(operation, 0, mutation)
	}
	return nil
}

func (c *Client) historyContext(ctx context.Context, req task.CreateRequest, operation string, identity ...string) context.Context {
	return task.WithHistoryScan(ctx, task.NewHistoryScan(c.history, req, c.runtimeScope, operation, identity...))
}
