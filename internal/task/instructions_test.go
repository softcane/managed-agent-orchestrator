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

func TestTeamInstructionsDescribePlanningAndReview(t *testing.T) {
	t.Parallel()
	instructions := TeamInstructions(Workflow{Role: "coordinator"})
	for _, term := range []string{"workflow_plan", "workflow_question", "workflow_review", "exact commits"} {
		if !strings.Contains(instructions, term) {
			t.Errorf("current instructions omit %q", term)
		}
	}
}
