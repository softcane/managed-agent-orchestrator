package main

import (
	"errors"
	"io"
	"net/netip"
	"net/url"
	"os"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/softcane/managed-agent-orchestrator/internal/anthropic"
	"github.com/softcane/managed-agent-orchestrator/internal/openai"
	"github.com/softcane/managed-agent-orchestrator/internal/provider"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"sigs.k8s.io/json"
)

const maxProvidersConfig = 64 << 10

var (
	configAlias         = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,128}$`)
	environmentVariable = regexp.MustCompile(`^[A-Z_][A-Z0-9_]{0,127}$`)
	providerID          = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,256}$`)
)

type providerConfig struct {
	Accounts []providerAccount `json:"accounts"`
}

type providerAccount struct {
	Name            string             `json:"name"`
	Provider        string             `json:"provider"`
	BaseURL         string             `json:"baseURL,omitempty"`
	WorkspaceID     string             `json:"workspaceID,omitempty"`
	OrganizationID  string             `json:"organizationID,omitempty"`
	ProjectID       string             `json:"projectID,omitempty"`
	APIKeyEnv       string             `json:"apiKeyEnv"`
	EnvironmentKeys map[string]string  `json:"environmentKeys,omitempty"`
	RetiredWork     []task.RetiredWork `json:"retiredWork,omitempty"`
}

func readProviderConfig(path string) (providerConfig, error) {
	file, err := os.Open(path)
	if err != nil {
		return providerConfig{}, errors.New("orchestrator: providers configuration unavailable")
	}
	defer func() { _ = file.Close() }()
	return parseProviderConfig(file)
}

func parseProviderConfig(reader io.Reader) (providerConfig, error) {
	var config providerConfig
	invalid := errors.New("orchestrator: invalid providers configuration")
	data, err := io.ReadAll(io.LimitReader(reader, maxProvidersConfig+1))
	if err != nil || len(data) > maxProvidersConfig || !utf8.Valid(data) {
		return providerConfig{}, invalid
	}
	if violations, err := json.UnmarshalStrict(data, &config); err != nil || len(violations) != 0 ||
		len(config.Accounts) == 0 || len(config.Accounts) > 128 {
		return providerConfig{}, invalid
	}

	seen := make(map[[2]string]bool, len(config.Accounts))
	for _, account := range config.Accounts {
		key := [2]string{account.Provider, account.Name}
		if seen[key] || !account.valid() {
			return providerConfig{}, invalid
		}
		seen[key] = true
	}
	return config, nil
}

func (a providerAccount) valid() bool {
	if !configAlias.MatchString(a.Name) || !environmentVariable.MatchString(a.APIKeyEnv) ||
		(a.BaseURL != "" && !validProviderURL(a.BaseURL)) {
		return false
	}
	switch a.Provider {
	case "anthropic":
		if len(a.RetiredWork) > 1000 {
			return false
		}
		retired := make(map[[2]string]bool, len(a.RetiredWork))
		for _, work := range a.RetiredWork {
			identity := [2]string{work.EnvironmentID, work.WorkID}
			if retired[identity] || a.EnvironmentKeys[work.EnvironmentID] == "" {
				return false
			}
			for _, id := range []string{work.EnvironmentID, work.WorkID, work.SessionID} {
				if len(id) > 128 || !providerID.MatchString(id) {
					return false
				}
			}
			retired[identity] = true
		}
		if a.OrganizationID != "" || a.ProjectID != "" ||
			(a.WorkspaceID != "" && (len(a.WorkspaceID) > 128 || !providerID.MatchString(a.WorkspaceID))) {
			return false
		}
		for id, env := range a.EnvironmentKeys {
			if len(id) > 128 || !providerID.MatchString(id) || !environmentVariable.MatchString(env) {
				return false
			}
		}
		return true
	case "openai":
		return a.WorkspaceID == "" && len(a.EnvironmentKeys) == 0 && len(a.RetiredWork) == 0 &&
			(a.OrganizationID == "" || providerID.MatchString(a.OrganizationID)) &&
			(a.ProjectID == "" || providerID.MatchString(a.ProjectID))
	default:
		return false
	}
}

func loopback(host string) bool {
	address, err := netip.ParseAddr(host)
	return err == nil && address.IsLoopback()
}

func validProviderURL(raw string) bool {
	base, err := url.Parse(raw)
	if err != nil || base.Hostname() == "" || base.User != nil || base.RawQuery != "" ||
		base.ForceQuery || base.Fragment != "" {
		return false
	}
	return base.Scheme == "https" ||
		(base.Scheme == "http" && (loopback(base.Hostname()) || strings.EqualFold(base.Hostname(), "localhost")))
}

func (c providerConfig) registryWithHistory(getenv func(string) string, history task.HistoryPageStore) (*provider.Registry, error) {
	accounts := make([]provider.Account, 0, len(c.Accounts))
	for _, account := range c.Accounts {
		runtime, err := account.runtimeWithHistory(getenv, history)
		if err != nil {
			return nil, errors.New("orchestrator: invalid provider credentials or account configuration")
		}
		accounts = append(accounts, provider.Account{Provider: account.Provider, Name: account.Name, Runtime: runtime})
	}
	return provider.New(accounts)
}

func (a providerAccount) runtimeWithHistory(getenv func(string) string, history task.HistoryPageStore) (task.TeamRuntime, error) {
	apiKey := getenv(a.APIKeyEnv)
	switch a.Provider {
	case "anthropic":
		keys := make(map[string]string, len(a.EnvironmentKeys))
		for id, env := range a.EnvironmentKeys {
			keys[id] = getenv(env)
		}
		return anthropic.New(anthropic.Config{
			History: history,
			BaseURL: a.BaseURL, Account: a.Name, WorkspaceID: a.WorkspaceID, APIKey: apiKey, EnvironmentKeys: keys, RetiredWork: a.RetiredWork,
		})
	case "openai":
		return openai.New(openai.Config{
			History: history,
			BaseURL: a.BaseURL, Account: a.Name, APIKey: apiKey,
			OrganizationID: a.OrganizationID, ProjectID: a.ProjectID,
		})
	default:
		return nil, task.ErrInvalid
	}
}
