package task

import "errors"

// SessionCreateFailure records bounded diagnostics from the original OpenAI
// create attempt. Definitive evidence is only supplied when no session could
// have been created. Raw provider error content is never stored.
type SessionCreateFailure struct {
	Stage                string `json:"stage"`
	HTTPStatus           int    `json:"http_status,omitempty"`
	Category             string `json:"category"`
	DefinitelyNotCreated bool   `json:"definitely_not_created"`
}

// Valid verifies the bounded diagnostic fields and the consistency of a
// definitive no-session receipt before a durable writer accepts it.
func (f SessionCreateFailure) Valid() bool {
	if f.HTTPStatus != 0 && (f.HTTPStatus < 100 || f.HTTPStatus > 599) {
		return false
	}
	switch f.Category {
	case "invalid_binding", "missing_input", "saved_agent_changed", "invalid_saved_settings",
		"instructions_too_long", "invalid_tools", "agent_readback_unverified", "encode_request",
		"build_request", "context_canceled", "transport_error", "response_read_error",
		"response_too_large", "response_decode_error", "ownership_unverified", "invalid_request",
		"unauthorized", "forbidden", "not_found", "rate_limited", "conflict", "request_timeout",
		"server_error", "unexpected_http_status", "invalid_request_agent", "invalid_request_agent_id",
		"insufficient_quota", "billing_hard_limit", "permission_denied", "unsupported_parameter", "unsupported_value",
		"invalid_api_key", "model_not_found", "invalid_model", "model_access_denied", "model_read_required", "missing_required_parameter",
		"api_key_spend_limit_exceeded", "project_spend_limit_exceeded", "organization_spend_limit_exceeded",
		"invalid_request_agent_tools", "invalid_request_agent_instructions", "invalid_request_agent_model",
		"invalid_request_agent_reasoning", "invalid_request_agent_text", "invalid_request_agent_service_tier",
		"invalid_request_agent_compaction", "invalid_request_agent_experimental", "invalid_request_agent_multi_agent",
		"invalid_request_environment", "invalid_request_environment_template_id", "invalid_request_workspace_directory",
		"invalid_request_container_size", "invalid_request_input", "invalid_request_metadata", "invalid_request_review":
	default:
		return false
	}
	switch f.Stage {
	case "validate_request", "prepare_request":
		return f.DefinitelyNotCreated && f.HTTPStatus == 0
	case "read_agent":
		return f.DefinitelyNotCreated
	case "verify_response":
		return !f.DefinitelyNotCreated
	case "dispatch":
		if !f.DefinitelyNotCreated {
			return true
		}
		switch f.HTTPStatus {
		case 0:
			return f.Category == "encode_request" || f.Category == "build_request" || f.Category == "context_canceled"
		case 400, 401, 403, 404, 422:
			return true
		}
	}
	return false
}

func createFailure(err error) *SessionCreateFailure {
	var diagnostic interface {
		CreateFailure() (stage string, status int, category string, definitelyNotCreated bool)
	}
	if !errors.As(err, &diagnostic) {
		return nil
	}
	stage, status, category, definitelyNotCreated := diagnostic.CreateFailure()
	failure := SessionCreateFailure{Stage: stage, HTTPStatus: status, Category: category, DefinitelyNotCreated: definitelyNotCreated}
	if !failure.Valid() {
		return nil
	}
	return &failure
}

func (r Record) confirmedNoSession() bool {
	return r.Workflow.Binding.Provider == "openai" && r.CreateAttempted && r.SessionID == "" &&
		r.RuntimeEnvironmentID == "" && r.RuntimeRemoteURL == "" && !r.ClaimAttempted && r.Claim == (Claim{}) &&
		r.CreateFailure != nil && r.CreateFailure.DefinitelyNotCreated && r.CreateFailure.Valid()
}

func (r Record) needsProviderCleanup() bool {
	return r.SessionID != "" || r.ClaimAttempted || r.CreateAttempted && !r.confirmedNoSession()
}
