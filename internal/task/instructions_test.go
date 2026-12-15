package task

import (
	"strings"
	"testing"
)

func TestTeamInstructionsUseApplicationResponseIDs(t *testing.T) {
	t.Parallel()
	instructions := TeamInstructions(Workflow{Role: "reviewer", Instructions: "Review the calculations."})
	for _, phrase := range []string{
		"Review the calculations.", "Response required: yes", "Application message ID",
		"Omit response IDs for notifications", "[Orchestrator message ...]", "transport metadata",
		"including recovery", "workflow_status", "workflow_read_message", "successful tool reply", "read request alone is insufficient",
	} {
		if !strings.Contains(instructions, phrase) {
			t.Fatalf("team instructions omit %q", phrase)
		}
	}
}

func TestCurrentContractAdvertisesRepositoryToolsWithoutExternalJobs(t *testing.T) {
	t.Parallel()
	workflow := Workflow{
		ContractVersion: DeadlineContract,

		Policy: &Policy{},
	}
	instructions := TeamInstructions(workflow)
	for _, term := range []string{"workflow_action", "experiment", "downstream jobs"} {
		if strings.Contains(instructions, term) {
			t.Errorf("current instructions advertised %q", term)
		}
	}
	for _, term := range []string{"workflow_plan", "workflow_question", "workflow_review", "exact commits"} {
		if !strings.Contains(instructions, term) {
			t.Errorf("current instructions omit %q", term)
		}
	}

	for _, tool := range TeamTools() {
		switch tool.Name {
		case "workflow_action", "workflow_actions", "workflow_publish", "workflow_checkout":
			t.Errorf("current tool registry includes %s", tool.Name)
		case "workflow_release":
			if strings.Contains(tool.Description, "concurrency slot") {
				t.Errorf("current release tool advertises a concurrency quota")
			}
		}
	}
}
