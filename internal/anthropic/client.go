// Package anthropic implements the Claude Managed Agents runtime contract.
package anthropic

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

const (
	// DefaultBaseURL is the hosted Claude API origin.
	DefaultBaseURL    = "https://api.anthropic.com"
	apiVersion        = "2026-10-21"
	managedAgentsBeta = "managed-agents-2026-04-01"
	requestTimeout    = 15 * time.Second
	maxResponseBytes  = 4 << 20
)

var nativeID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

// Config supplies the account scope and separate API and environment credentials.
type Config struct {
	BaseURL         string
	Account         string
	WorkspaceID     string
	APIKey          string
	EnvironmentID   string
	EnvironmentKey  string
	EnvironmentKeys map[string]string
	RetiredWork     []task.RetiredWork
	HTTPClient      *http.Client
	History         task.HistoryPageStore
}

// Client implements the task runtime for a dedicated Claude environment.
type Client struct {
	baseURL         string
	queueEndpoint   string
	account         string
	workspaceID     string
	apiKey          string
	environmentKeys map[string]string
	retiredWork     map[string]task.RetiredWork
	retiredScopes   map[string]string
	httpClient      http.Client
	history         task.HistoryPageStore
}

// New constructs a runtime client without making provider requests.
func New(cfg Config) (*Client, error) {
	if cfg.Account == "" || !validCredential(cfg.APIKey) ||
		(cfg.WorkspaceID != "" && !nativeID.MatchString(cfg.WorkspaceID)) {
		return nil, fmt.Errorf("%w: invalid anthropic runtime configuration", task.ErrInvalid)
	}
	if cfg.BaseURL == "" {
		cfg.BaseURL = DefaultBaseURL
	}
	base, err := url.Parse(cfg.BaseURL)
	if err != nil || (base.Scheme != "https" && base.Scheme != "http") ||
		base.Hostname() == "" || base.User != nil || base.RawQuery != "" || base.ForceQuery || base.Fragment != "" ||
		(base.Scheme == "http" && !loopbackHost(base.Hostname())) {
		return nil, fmt.Errorf("%w: invalid anthropic API base URL", task.ErrInvalid)
	}
	var client http.Client
	if cfg.HTTPClient != nil {
		client = *cfg.HTTPClient
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	environmentKeys := make(map[string]string, len(cfg.EnvironmentKeys)+1)
	for id, key := range cfg.EnvironmentKeys {
		if !nativeID.MatchString(id) || !validCredential(key) {
			return nil, fmt.Errorf("%w: invalid anthropic environment credential configuration", task.ErrInvalid)
		}
		environmentKeys[id] = key
	}
	if cfg.EnvironmentID != "" || cfg.EnvironmentKey != "" {
		if !nativeID.MatchString(cfg.EnvironmentID) || !validCredential(cfg.EnvironmentKey) ||
			(environmentKeys[cfg.EnvironmentID] != "" && environmentKeys[cfg.EnvironmentID] != cfg.EnvironmentKey) {
			return nil, fmt.Errorf("%w: invalid anthropic environment credential configuration", task.ErrInvalid)
		}
		environmentKeys[cfg.EnvironmentID] = cfg.EnvironmentKey
	}
	retiredWork, retiredScopes, err := validateRetiredWork(cfg.RetiredWork, environmentKeys)
	if err != nil {
		return nil, err
	}
	return &Client{
		baseURL: strings.TrimRight(base.String(), "/"), queueEndpoint: queueEndpoint(*base), account: cfg.Account,
		workspaceID: cfg.WorkspaceID, apiKey: cfg.APIKey, environmentKeys: environmentKeys,
		httpClient: client, history: cfg.History, retiredWork: retiredWork, retiredScopes: retiredScopes,
	}, nil
}

func validateRetiredWork(records []task.RetiredWork, environmentKeys map[string]string) (map[string]task.RetiredWork, map[string]string, error) {
	if len(records) > 1000 {
		return nil, nil, task.ErrInvalid
	}
	byIdentity := make(map[string]task.RetiredWork, len(records))
	byEnvironment := make(map[string][]string)
	for _, record := range records {
		if !nativeID.MatchString(record.EnvironmentID) || !nativeID.MatchString(record.WorkID) ||
			!nativeID.MatchString(record.SessionID) || environmentKeys[record.EnvironmentID] == "" {
			return nil, nil, fmt.Errorf("%w: invalid anthropic retired work configuration", task.ErrInvalid)
		}
		key := record.EnvironmentID + "\x00" + record.WorkID
		if _, exists := byIdentity[key]; exists {
			return nil, nil, fmt.Errorf("%w: duplicate anthropic retired work identity", task.ErrInvalid)
		}
		byIdentity[key] = record
		byEnvironment[record.EnvironmentID] = append(byEnvironment[record.EnvironmentID], record.WorkID+"\x00"+record.SessionID)
	}
	scopes := make(map[string]string, len(byEnvironment))
	for environmentID, identities := range byEnvironment {
		sort.Strings(identities)
		raw, _ := json.Marshal(identities)
		digest := sha256.Sum256(raw)
		scopes[environmentID] = hex.EncodeToString(digest[:])
	}
	return byIdentity, scopes, nil
}

func (c *Client) scopeWithRetiredWork(scope, environmentID string) string {
	retired := c.retiredScopes[environmentID]
	if retired == "" {
		return scope
	}
	input := "anthropic-runtime-retired-v1\x00" + scope + "\x00" + retired
	digest := sha256.Sum256([]byte(input))
	return hex.EncodeToString(digest[:])
}

func queueEndpoint(base url.URL) string {
	base.Host = strings.ToLower(base.Host)
	port := base.Port()
	if (base.Scheme == "https" && port == "443") || (base.Scheme == "http" && port == "80") {
		base.Host = strings.TrimSuffix(base.Host, ":"+port)
	}
	return strings.TrimRight(base.String(), "/")
}

func loopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	addr, err := netip.ParseAddr(host)
	return err == nil && addr.Unmap().IsLoopback()
}

func validCredential(value string) bool {
	if value == "" {
		return false
	}
	for i := range len(value) {
		if value[i] <= ' ' || value[i] == 0x7f {
			return false
		}
	}
	return true
}

// ValidateBinding checks that an accepted binding belongs to this runtime configuration.
func (c *Client) ValidateBinding(binding task.Binding) error {
	if binding.RuntimeScope == "" {
		return fmt.Errorf("%w: anthropic binding has no accepted runtime scope", task.ErrInvalid)
	}
	// Original single-assignment snapshots predate explicit queue identities.
	if binding.Mode == task.SelfHosted && binding.QueueScope == "" {
		return fmt.Errorf("%w: anthropic binding has no accepted queue scope", task.ErrInvalid)
	}
	return c.validateConfiguredBinding(binding)
}

func (c *Client) runtimeScope(environmentID string) string {
	if c.workspaceID == "" {
		return c.inferredWorkspaceScope(environmentID, "")
	}
	input := fmt.Sprintf("anthropic-runtime-v1 %q %q %q %q", c.baseURL, c.workspaceID, c.account, environmentID)
	digest := sha256.Sum256([]byte(input))
	return c.scopeWithRetiredWork(hex.EncodeToString(digest[:]), environmentID)
}

func (c *Client) bindingScope(binding task.Binding) string {
	if binding.Mode == "" {
		return c.runtimeScope(binding.EnvironmentID)
	}
	if c.workspaceID == "" {
		return c.inferredWorkspaceScope(binding.EnvironmentID, binding.Mode)
	}
	input := fmt.Sprintf("anthropic-runtime-v2 %q %q %q %q %q",
		c.baseURL, c.workspaceID, c.account, binding.EnvironmentID, binding.Mode)
	digest := sha256.Sum256([]byte(input))
	return c.scopeWithRetiredWork(hex.EncodeToString(digest[:]), binding.EnvironmentID)
}

// Credential-bound scope is required when Claude chooses the workspace from
// the API key. Only the complete, domain-separated scope is persisted.
func (c *Client) inferredWorkspaceScope(environmentID, mode string) string {
	input := fmt.Sprintf("anthropic-runtime-v3 %q %q %q %q", c.baseURL, c.account, environmentID, mode)
	mac := hmac.New(sha256.New, []byte(c.apiKey))
	_, _ = mac.Write([]byte(input))
	return c.scopeWithRetiredWork(hex.EncodeToString(mac.Sum(nil)), environmentID)
}

func (c *Client) queueScope(environmentID string) string {
	input := fmt.Sprintf("anthropic-queue-v1 %q %q %q", c.queueEndpoint, c.workspaceID, environmentID)
	digest := sha256.Sum256([]byte(input))
	return hex.EncodeToString(digest[:])
}

func (c *Client) validateConfiguredBinding(binding task.Binding) error {
	if binding.BudgetUSDCents != 0 || binding.TimeoutSeconds != 0 {
		return fmt.Errorf("%w: removed session policy", task.ErrInvalid)
	}
	if binding.QueueScope != "" &&
		(!task.IsSelfHosted(binding) || binding.QueueScope != c.queueScope(binding.EnvironmentID)) {
		return fmt.Errorf("%w: anthropic queue scope differs from runtime configuration", task.ErrInvalid)
	}
	if binding.Provider != "anthropic" || binding.Account != c.account ||
		!nativeID.MatchString(binding.EnvironmentID) || !nativeID.MatchString(binding.AgentID) ||
		(binding.RuntimeScope != "" && binding.RuntimeScope != c.bindingScope(binding)) ||
		binding.AgentVersion < 0 || binding.AgentVersion > 1<<31-1 ||
		(binding.Review != "" && !strings.EqualFold(binding.Review, "none")) || binding.ContainerSize != "" ||
		(!task.IsSelfHosted(binding) && binding.Mode != task.Hosted) ||
		(task.IsSelfHosted(binding) && c.environmentKeys[binding.EnvironmentID] == "") {
		return fmt.Errorf("%w: anthropic binding differs from runtime configuration", task.ErrInvalid)
	}
	return nil
}

type apiError struct {
	Operation string
	Status    int
	Kind      error
}

func (e *apiError) Error() string {
	if e.Status > 0 {
		return fmt.Sprintf("anthropic %s: HTTP %d: %s", e.Operation, e.Status, e.Kind)
	}
	return fmt.Sprintf("anthropic %s: %s", e.Operation, e.Kind)
}

func (e *apiError) Unwrap() error { return e.Kind }

func failure(operation string, status int, mutation bool) error {
	kind := task.ErrUnavailable
	switch status {
	case http.StatusNotFound:
		kind = task.ErrNotFound
	case http.StatusConflict:
		if !mutation {
			kind = task.ErrConflict
		} else {
			kind = task.ErrUnknown
		}
	case http.StatusBadRequest, http.StatusUnprocessableEntity:
		kind = task.ErrInvalid
	default:
		if mutation && (status == 0 || status >= 500 || status == http.StatusRequestTimeout ||
			status == http.StatusTooEarly || status >= 300 && status < 400) {
			kind = task.ErrUnknown
		}
	}
	return &apiError{Operation: operation, Status: status, Kind: kind}
}

func (c *Client) request(ctx context.Context, operation, method, path string, query url.Values, body, output any, environmentID string) error {
	return c.requestWithStatus(ctx, operation, method, path, query, body, output, environmentID, nil)
}

// requestWithStatus optionally retains only the HTTP status for a durable,
// secret-free observation. Error matching and mutation retry behavior are shared
// with request; response bodies and provider error messages are never exposed.
func (c *Client) requestWithStatus(ctx context.Context, operation, method, path string, query url.Values, body, output any, environmentID string, observedStatus *int) error {
	mutation := method != http.MethodGet || operation == "poll work"
	var raw []byte
	if body != nil {
		var err error
		raw, err = json.Marshal(body)
		if err != nil {
			return fmt.Errorf("%w: encode anthropic request", task.ErrInvalid)
		}
	}
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()

	endpoint := c.baseURL + path
	if encoded := query.Encode(); encoded != "" {
		endpoint += "?" + encoded
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, bytes.NewReader(raw))
	if err != nil {
		return fmt.Errorf("%w: build anthropic request", task.ErrInvalid)
	}
	req.Header.Set("Anthropic-Version", apiVersion)
	req.Header.Set("Anthropic-Beta", managedAgentsBeta)
	req.Header.Set("Accept", "application/json")
	if environmentID != "" {
		key := c.environmentKeys[environmentID]
		if key == "" {
			return fmt.Errorf("%w: anthropic work requires a configured environment credential", task.ErrInvalid)
		}
		req.Header.Set("Authorization", "Bearer "+key)
	} else {
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
		if c.workspaceID != "" {
			req.Header.Set("Anthropic-Workspace-Id", c.workspaceID)
		}
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if mutation {
		req.GetBody = nil
		// A poll reserves work even though the API uses GET. Keep its empty
		// body non-rewindable so Transport cannot replay a poll it sent.
		if method == http.MethodGet {
			req.Body = io.NopCloser(bytes.NewReader(nil))
		}
	}

	resp, err := c.httpClient.Do(req)
	if resp != nil && observedStatus != nil {
		*observedStatus = resp.StatusCode
	}
	if err != nil {
		return failure(operation, 0, mutation)
	}
	defer func() {
		// The response is verified separately from its transport cleanup.
		_ = resp.Body.Close()
	}()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return failure(operation, resp.StatusCode, mutation)
	}
	if output == nil {
		// Callers use a follow-up read wherever successful deletion needs proof.
		return nil
	}
	if resp.StatusCode == http.StatusNoContent && operation == "poll work" {
		return nil
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil || len(data) > maxResponseBytes || json.Unmarshal(data, output) != nil {
		return failure(operation, 0, mutation)
	}
	return nil
}

func (c *Client) historyContext(ctx context.Context, req task.CreateRequest, operation string, identity ...string) context.Context {
	return task.WithHistoryScan(ctx, task.NewHistoryScan(c.history, req, c.bindingScope(req.Workflow.Binding), operation, identity...))
}
