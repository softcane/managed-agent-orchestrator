package main

import (
	"strings"
	"testing"
)

func TestProviderConfigRetiredWorkIsExplicitAndScoped(t *testing.T) {
	t.Parallel()
	valid := `{"accounts":[{"provider":"anthropic","name":"fixture","apiKeyEnv":"API_KEY","environmentKeys":{"env_old":"ENV_KEY"},"retiredWork":[{"environment_id":"env_old","work_id":"work_old","session_id":"sesn_old"}]}]}`
	config, err := parseProviderConfig(strings.NewReader(valid))
	if err != nil || len(config.Accounts[0].RetiredWork) != 1 {
		t.Fatalf("valid retired work rejected: %v", err)
	}
	for _, raw := range []string{
		strings.Replace(valid, `"environment_id":"env_old"`, `"environment_id":"env_other"`, 1),
		strings.Replace(valid, `"work_id":"work_old"`, `"work_id":"../foreign"`, 1),
		strings.Replace(valid, `"provider":"anthropic"`, `"provider":"openai"`, 1),
		strings.Replace(valid, `"session_id":"sesn_old"`, `"session_id":""`, 1),
	} {
		if _, err := parseProviderConfig(strings.NewReader(raw)); err == nil {
			t.Fatal("unscoped retired work accepted")
		}
	}
}

func TestProviderConfig(t *testing.T) {
	t.Parallel()
	valid := `{"accounts":[
		{"provider":"anthropic","name":"fixture","apiKeyEnv":"CLAUDE_FIXTURE","environmentKeys":{"env-a":"WORKER_FIXTURE"}},
		{"provider":"openai","name":"fixture","apiKeyEnv":"OPENAI_FIXTURE","baseURL":"http://127.0.0.1:9000","projectID":"proj_fixture"}
	]}`
	config, err := parseProviderConfig(strings.NewReader(valid))
	if err != nil {
		t.Fatal(err)
	}
	var read []string
	if _, err := config.registryWithHistory(func(key string) string {
		read = append(read, key)
		return "fixture-value"
	}, nil); err != nil {
		t.Fatal(err)
	}
	if len(read) != 3 || read[0] != "CLAUDE_FIXTURE" || read[1] != "WORKER_FIXTURE" || read[2] != "OPENAI_FIXTURE" {
		t.Fatalf("wrong credential lookups: %v", read)
	}
	for _, invalid := range []string{
		`{"accounts":[]}`,
		`{"accounts":[{"provider":"openai","name":"test","apiKey":"plaintext"}]}`,
		`{"accounts":[{"provider":"openai","name":"test","apiKeyEnv":"FIRST_ENV","apiKeyEnv":"SECOND_ENV"}]}`,
		`{"accounts":[{"provider":"openai","name":"test","apiKeyEnv":"sk-plaintext"}]}`,
		`{"accounts":[{"provider":"openai","name":"test","apiKeyEnv":"OPENAI_FIXTURE","baseURL":"http://remote.example"}]}`,
		`{"accounts":[{"provider":"openai","name":"test","apiKeyEnv":"OPENAI_FIXTURE","baseURL":"https://credential@example.com"}]}`,
		`{"accounts":[{"provider":"openai","name":"test","apiKeyEnv":"OPENAI_FIXTURE","workspaceID":"other"}]}`,
		valid + `{}`,
		valid + strings.Repeat(" ", maxProvidersConfig),
	} {
		if _, err := parseProviderConfig(strings.NewReader(invalid)); err == nil || err.Error() != "orchestrator: invalid providers configuration" {
			t.Fatal("invalid configuration did not return the fixed error")
		}
	}
}
