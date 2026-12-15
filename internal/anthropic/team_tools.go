package anthropic

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

type customTool struct {
	Type        string          `json:"type"`
	Name        string          `json:"name"`
	Description string          `json:"description"`
	InputSchema json.RawMessage `json:"input_schema"`
}

func workflowTools() []customTool {
	definitions := task.TeamTools()
	tools := make([]customTool, 0, len(definitions))
	for _, definition := range definitions {
		tools = append(tools, customTool{
			Type: "custom", Name: definition.Name, Description: definition.Description,
			InputSchema: json.RawMessage(definition.Schema),
		})
	}
	return tools
}

func managedToolName(name string) bool {
	for _, definition := range task.TeamTools() {
		if name == definition.Name {
			return true
		}
	}
	return false
}

func managedPrompt(req task.CreateRequest) string {
	var prompt strings.Builder
	fmt.Fprintf(&prompt, "Assigned work:\n%s", req.Text)
	outputs := task.Outputs(req.Workflow)
	if len(outputs) > 0 {
		prompt.WriteString("\n\nDeclared outputs:")
		for _, name := range slices.Sorted(maps.Keys(outputs)) {
			fmt.Fprintf(&prompt, "\n- %s (%s)", name, outputs[name])
		}
	}
	return prompt.String()
}

func composeTeamSystem(saved json.RawMessage, instructions string) (string, error) {
	const maxSystemCharacters = 100_000
	var system string
	if len(saved) > 0 && json.Unmarshal(saved, &system) != nil {
		return "", fmt.Errorf("%w: anthropic saved system prompt must be a string or null", task.ErrInvalid)
	}
	if system == "" {
		system = instructions
	} else {
		system += "\n\n" + instructions
	}
	if utf8.RuneCountInString(system) > maxSystemCharacters {
		return "", fmt.Errorf("%w: anthropic team system prompt exceeds the session limit", task.ErrInvalid)
	}
	return system, nil
}

func mergeManagedTools(agent agentResource, tools []customTool) ([]json.RawMessage, error) {
	reserved := make(map[string]bool, len(tools))
	for _, tool := range tools {
		reserved[tool.Name] = true
	}
	merged := make([]json.RawMessage, 0, len(agent.Tools)+len(tools))
	for _, raw := range agent.Tools {
		var existing struct {
			Type string `json:"type"`
			Name string `json:"name"`
		}
		if json.Unmarshal(raw, &existing) != nil || existing.Type == "" {
			return nil, fmt.Errorf("%w: anthropic agent tool could not be preserved", task.ErrInvalid)
		}
		if task.RetiredExternalTool(existing.Name) {
			continue
		}
		if reserved[existing.Name] {
			if existing.Type != "custom" {
				return nil, fmt.Errorf("%w: anthropic agent tool has a conflicting reserved name", task.ErrInvalid)
			}
			continue
		}
		if strings.HasPrefix(existing.Name, "workflow_") {
			return nil, fmt.Errorf("%w: anthropic agent tool uses an unrecognized workflow name", task.ErrInvalid)
		}
		merged = append(merged, raw)
	}
	for _, tool := range tools {
		raw, err := json.Marshal(tool)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid anthropic workflow tool schema", task.ErrInvalid)
		}
		merged = append(merged, raw)
	}
	return merged, nil
}
