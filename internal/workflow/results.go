package workflow

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

var revisionPattern = regexp.MustCompile(`^([a-fA-F0-9]{40}|[a-fA-F0-9]{64})$`)

type resultInput struct {
	CompleteTask *bool                            `json:"complete_task"`
	Repositories map[string]task.RepositoryCommit `json:"repositories"`
	TestReport   string                           `json:"test_report"`
	RespondingTo []string                         `json:"responding_to"`
	Outcome      string                           `json:"outcome"`
	Outputs      []struct {
		Name         string `json:"name"`
		Kind         string `json:"kind"`
		Content      string `json:"content"`
		BaseRevision string `json:"base_revision"`
	} `json:"outputs"`
	References  []string `json:"references"`
	Limitations string   `json:"limitations"`
}

func (e *Engine) result(r *Record, m Member, actionID string, input resultInput) (string, *Result, error) {
	if !slices.Contains([]string{"success", "failed", "cancelled", "incomplete"}, input.Outcome) {
		return "", nil, errors.New("result requires an explicit outcome")
	}
	if input.CompleteTask == nil {
		return "", nil, errors.New("result requires an explicit complete_task decision")
	}
	completeTask := *input.CompleteTask
	if completeTask && m.Role != "coordinator" {
		return "", nil, errors.New("only the coordinator may complete the task")
	}
	if m.Workflow.CloseAfterResult && m.ResultID != "" {
		return "", nil, errors.New("this assignment already submitted its terminal result")
	}
	if len(input.Outputs) > 8 || len(input.Limitations) > 8192 || len(input.TestReport) > 8192 {
		return "", nil, errors.New("result exceeds bounded output or reference limits")
	}
	if err := validateResponses(*r, m.ID, input.RespondingTo); err != nil {
		return "", nil, err
	}
	if input.Outcome == "success" && (completeTask || m.Role != "coordinator") {
		for _, delivery := range r.Deliveries {
			if delivery.SupersededBy == "" && delivery.RecipientID == m.ID && delivery.RequiresResponse && !delivery.Responded && !slices.Contains(input.RespondingTo, delivery.ID) {
				return "", nil, errors.New("successful result must identify every outstanding request in responding_to")
			}
		}
	}
	refs := map[string]bool{}
	for _, id := range input.References {
		if refs[id] {
			return "", nil, errors.New("duplicate result reference")
		}
		if _, ok := resultReference(*r, id); !ok {
			return "", nil, errors.New("result reference does not belong to this task")
		}
		refs[id] = true
	}
	if input.Outcome == "success" {
		for _, dependency := range m.Dependencies {
			if !refs[dependency] {
				return "", nil, errors.New("successful result must reference its accepted dependencies")
			}
		}
	}
	outputs, err := validateOutputs(m.Workflow, input, completeTask || m.Role != "coordinator")
	if err != nil {
		return "", nil, err
	}
	if completeTask && input.Outcome == "success" {
		if len(r.Repositories) > 0 && r.Workflow.Policy != nil && r.Workflow.Policy.RequireIndependentReview {
			for _, output := range outputs {
				if output.Kind == "patch" {
					return "", nil, errors.New("reviewed repository delivery must use exact Git commits as its change evidence")
				}
			}
		}
		if err := checkCompletion(*r, refs, input.Limitations); err != nil {
			return "", nil, err
		}
	}

	result := Result{CompleteTask: completeTask, Repositories: input.Repositories, TestReport: input.TestReport, ID: "result-" + hash([]string{r.ID, actionID})[:32], TaskID: r.ID, Namespace: r.Namespace, MemberID: m.ID, Role: m.Role, WorkKey: m.WorkKey, Outcome: input.Outcome, Outputs: outputs, References: input.References, Limitations: input.Limitations, ActionID: actionID, CreatedAt: e.Now().UTC()}
	result.RespondingTo = input.RespondingTo
	if result.TestReport != "" {
		result.TestReportSource = "agent_reported"
	}
	index := memberIndex(*r, m.ID)
	if index < 0 {
		return "", nil, task.ErrConflict
	}
	respond(r, m.ID, input.RespondingTo)
	r.Results = append(r.Results, resultRef(result))
	if m.Role != "coordinator" || completeTask {
		r.Members[index].ResultID = result.ID
		r.Members[index].Outcome = result.Outcome
	}
	if completeTask {
		r.CompletedRevision = r.WorkRevision
		r.LatestResultID = result.ID
		r.State = "incomplete"
		if input.Outcome == "success" {
			r.State = "completed"
		}
	} else {
		r.WorkRevision++
		if m.Role != "coordinator" {
			enqueueResult(r, result)
		}
	}
	return encode(map[string]string{"result_id": result.ID, "acceptance": "committed"}), &result, nil
}

func validateOutputs(spec task.Workflow, input resultInput, terminal bool) ([]Output, error) {
	declared := task.Outputs(spec)
	seen := map[string]bool{}
	outputs := make([]Output, 0, len(input.Outputs))
	total := 0
	for _, out := range input.Outputs {
		if seen[out.Name] || out.Name == "" || declared[out.Name] != out.Kind {
			return nil, errors.New("output names and kinds must match the declared role")
		}
		seen[out.Name] = true
		total += len(out.Content)
		if len(out.Content) > task.MaxResultBytes || total > 1<<20 || !utf8.ValidString(out.Content) || strings.TrimSpace(out.Content) == "" {
			return nil, errors.New("output content is empty, invalid UTF-8 or too large")
		}
		switch out.Kind {
		case "text":
		case "json":
			if !json.Valid([]byte(out.Content)) {
				return nil, errors.New("JSON output must contain one valid JSON value")
			}
		case "patch":
			if !revisionPattern.MatchString(out.BaseRevision) || !strings.Contains(out.Content, "diff --git ") {
				return nil, errors.New("patch output requires a full base Git revision and unified git diff")
			}
		default:
			return nil, errors.New("unsupported output kind")
		}
		digest := sha256.Sum256([]byte(out.Content))
		outputs = append(outputs, Output{Name: out.Name, Kind: out.Kind, Content: out.Content, SHA256: hex.EncodeToString(digest[:]), BaseRevision: out.BaseRevision})
	}
	if terminal && input.Outcome == "success" {
		for name := range declared {
			if !seen[name] {
				return nil, errors.New("successful result is missing a declared output")
			}
		}
	}
	return outputs, nil
}

func checkCompletion(r Record, references map[string]bool, limitations string) error {
	for _, required := range r.Workflow.RequiredWork {
		found := false
		for _, m := range r.Members {
			if m.WorkKey == required.Key && m.Role == required.Role && m.Outcome == "success" && m.ResultID != "" && !m.AwaitingResponse {
				if !references[m.ResultID] {
					return errors.New("final result must reference the latest required-work evidence")
				}
				found = true
			}
		}
		if !found {
			return errors.New("required work does not yet have a successful saved result")
		}
	}
	for _, m := range r.Members {
		if m.Role == "coordinator" {
			continue
		}
		if m.Outcome == "" || m.AwaitingResponse {
			return errors.New("accepted assignments or requested responses remain outstanding")
		}
		if m.Outcome != "success" && !replacedFailure(r, m) && (!references[m.ResultID] || strings.TrimSpace(limitations) == "") {
			return errors.New("unresolved failed work must be explicitly referenced and described in limitations")
		}
	}
	for _, d := range r.Deliveries {
		if !DeliveryReceived(r, d) && d.SupersededBy == "" {
			return errors.New("team messages or result handoffs remain unconfirmed")
		}
	}
	for _, a := range r.Actions {
		if a.Held && !a.Retired {
			return errors.New("a workflow tool reply remains uncertain")
		}
	}
	return nil
}

func replacedFailure(r Record, failed Member) bool {
	if failed.WorkKey == "" {
		return false
	}
	for _, m := range r.Members {
		if m.ID != failed.ID && m.WorkKey == failed.WorkKey && m.Role == failed.Role && m.Outcome == "success" && !m.AwaitingResponse {
			return true
		}
	}
	return false
}
