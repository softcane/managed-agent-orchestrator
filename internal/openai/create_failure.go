package openai

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
)

// createFailure records safe diagnostic facts and whether creation could have
// occurred. The underlying error only contains locally generated information.
type createFailure struct {
	cause                error
	stage                string
	status               int
	category             string
	definitelyNotCreated bool
}

func (e *createFailure) Error() string {
	return fmt.Sprintf("OpenAI create session %s (status %d, category %s): %v", e.stage, e.status, e.category, e.cause)
}

func (e *createFailure) Unwrap() error { return e.cause }

func (e *createFailure) CreateFailure() (stage string, status int, category string, definitelyNotCreated bool) {
	return e.stage, e.status, e.category, e.definitelyNotCreated
}

func creationFailed(stage, category string, status int, cause error) error {
	definite := stage != "dispatch" && stage != "verify_response"
	var apiErr *apiError
	if errors.As(cause, &apiErr) {
		status, category = apiErr.status, apiErr.category
		if stage == "dispatch" {
			definite = apiErr.notDispatched || definitelyRejected(status)
		}
	}
	return &createFailure{
		cause: cause, stage: stage, status: status, category: category, definitelyNotCreated: definite,
	}
}

func definitelyRejected(status int) bool {
	switch status {
	case http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound, http.StatusUnprocessableEntity:
		return true
	default:
		return false
	}
}

func httpFailureCategory(status int) string {
	switch status {
	case http.StatusBadRequest, http.StatusUnprocessableEntity:
		return "invalid_request"
	case http.StatusUnauthorized:
		return "unauthorized"
	case http.StatusForbidden:
		return "forbidden"
	case http.StatusNotFound:
		return "not_found"
	case http.StatusTooManyRequests:
		return "rate_limited"
	case http.StatusConflict:
		return "conflict"
	case http.StatusRequestTimeout:
		return "request_timeout"
	}
	if status >= 500 && status <= 599 {
		return "server_error"
	}
	return "unexpected_http_status"
}

// providerFailureCategory reads a small error body solely to map recognized
// errors to locally defined categories. The original provider data is discarded.
func providerFailureCategory(body io.Reader, fallback string) string {
	const maxErrorBytes = 64 << 10
	raw, err := io.ReadAll(io.LimitReader(body, maxErrorBytes+1))
	if err != nil || len(raw) > maxErrorBytes {
		return fallback
	}
	var response struct {
		Error struct {
			Code    string `json:"code"`
			Param   string `json:"param"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if json.Unmarshal(raw, &response) != nil {
		return fallback
	}
	if fallback == "forbidden" {
		message := strings.ToLower(response.Error.Message)
		if strings.Contains(message, "model") && strings.Contains(message, "requires") &&
			strings.Contains(message, "read") && strings.Contains(message, "access") {
			return "model_read_required"
		}
		if modelAccessDenied(message) {
			return "model_access_denied"
		}
	}
	// No provider string is returned verbatim, even for known codes.
	switch response.Error.Code {
	case "insufficient_quota":
		return "insufficient_quota"
	case "billing_hard_limit_reached":
		return "billing_hard_limit"
	case "api_key_spend_limit_exceeded":
		return "api_key_spend_limit_exceeded"
	case "project_spend_limit_exceeded":
		return "project_spend_limit_exceeded"
	case "organization_spend_limit_exceeded":
		return "organization_spend_limit_exceeded"
	case "permission_denied":
		return "permission_denied"
	case "unsupported_parameter":
		return "unsupported_parameter"
	case "unsupported_value":
		return "unsupported_value"
	case "invalid_api_key":
		return "invalid_api_key"
	case "model_not_found":
		return "model_not_found"
	case "invalid_model":
		return "invalid_model"
	case "missing_required_parameter":
		return "missing_required_parameter"
	}
	if fallback != "invalid_request" {
		return fallback
	}
	// Parameter paths can include array indices and nested keys. Identify
	// only the known parent field to avoid retaining sensitive path segments.
	for _, field := range []struct {
		path     string
		category string
	}{
		{"agent.tools", "invalid_request_agent_tools"},
		{"agent.instructions", "invalid_request_agent_instructions"},
		{"agent.model", "invalid_request_agent_model"},
		{"agent.reasoning", "invalid_request_agent_reasoning"},
		{"agent.text", "invalid_request_agent_text"},
		{"agent.service_tier", "invalid_request_agent_service_tier"},
		{"agent.compaction", "invalid_request_agent_compaction"},
		{"agent.experimental", "invalid_request_agent_experimental"},
		{"agent.multi_agent", "invalid_request_agent_multi_agent"},
		{"agent", "invalid_request_agent"},
		{"agent_id", "invalid_request_agent_id"},
		{"environment.environment_template_id", "invalid_request_environment_template_id"},
		{"environment.workspace_directory", "invalid_request_workspace_directory"},
		{"environment.container_size", "invalid_request_container_size"},
		{"environment", "invalid_request_environment"},
		{"input", "invalid_request_input"},
		{"metadata", "invalid_request_metadata"},
		{"review", "invalid_request_review"},
	} {
		param := response.Error.Param
		if param == field.path || strings.HasPrefix(param, field.path+".") || strings.HasPrefix(param, field.path+"[") {
			return field.category
		}
	}
	return fallback
}

func modelAccessDenied(message string) bool {
	if !strings.Contains(message, "model") {
		return false
	}
	return strings.Contains(message, "not have access") ||
		strings.Contains(message, "don't have access") ||
		strings.Contains(message, "access denied") ||
		strings.Contains(message, "not authorized to access") ||
		strings.Contains(message, "not allowed to access") ||
		strings.Contains(message, "cannot access")
}
