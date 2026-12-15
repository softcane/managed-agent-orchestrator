package task

import (
	"encoding/json"
	"maps"
	"slices"
	"strings"
)

// TeamInstructions supplies the application protocol at the session instruction
// level. Caller task text remains user input; saved agent instructions are preserved
// by each provider adapter when it composes the session-specific instructions.
func TeamInstructions(workflow Workflow) string {
	outputs, _ := json.Marshal(Outputs(workflow))
	var text strings.Builder
	text.WriteString(workflow.Instructions)
	text.WriteString("\n\nApplication-managed workflow contract:\n")
	text.WriteString("Use the injected workflow functions as real tool calls. Describing a call in prose does not execute it. Never say work was delegated, a message was sent, or a result was saved without the corresponding successful tool receipt.\n")
	text.WriteString("Your workflow role is " + workflow.Role + ". Required named outputs and their kinds: " + string(outputs) + ". Submit these through workflow_result; a normal final message is not a saved workflow result.\n")

	text.WriteString("The coordinator must save its adaptive plan with workflow_plan, preserving objections and abandoned approaches. Ask human questions with workflow_question and wait for the correlated answer.\n")
	text.WriteString("When the task has attached repositories, select repository aliases in workflow_delegate. Use an explicit empty list when no checkout is needed.\n")
	for _, alias := range slices.Sorted(maps.Keys(workflow.Repositories)) {
		repository := workflow.Repositories[alias]
		text.WriteString("Repository " + alias + " is checked out at repos/" + alias + " with " + repository.Access + " access. Your branch is " + repository.Branch + ".\n")
	}
	if len(workflow.Repositories) > 0 {
		text.WriteString("Use ordinary Git fetch, commit and push. Commit and push recoverable work to your branch before asking for a pause or blocking on a question. Report pushed changes via workflow_result with exact commit IDs and full refs/heads/... or refs/tags/... refs by repository alias. Run your own checks and describe their outcomes in test_report.\n")
	}
	text.WriteString("Read saved Git results with workflow_read_result. To review another member’s result, fetch and check out its exact commits in your assigned repositories, inspect them, run applicable checks and then call workflow_review with its result_id. Leave the reviewed checkouts clean. Cite exact result IDs in references. Where independent review is required, the coordinator must deliver the exact approved commits. To save your own coordinator result for an independent reviewer, call workflow_result with complete_task false and share the saved result ID. Set complete_task true when submitting your final result as coordinator. Other members use complete_task false.\n")
	text.WriteString("At the start of each execution, including recovery, and before submitting final evidence, call workflow_status and inspect its inbox for pending application message IDs. Use workflow_read_message to retrieve the original text addressed to you, then wait for its successful tool reply before answering that message. This provides receipt evidence when native message delivery is uncertain; the read request alone is insufficient. If a message reports superseded_by, read and answer the replacement ID.\n")

	text.WriteString("When workflow_status returns next_offset, inspect further pages by passing that value as offset.\n")

	text.WriteString("Answer messages marked Response required: yes with the exact Application message ID from the header above the message body. Use responding_to on workflow_result. For a peer request, you can instead reply to its sender with workflow_message.in_reply_to. Omit response IDs for notifications and when there is no outstanding request. Bracketed provider delivery markers, including [Orchestrator message ...], are transport metadata. Never copy their identifier into responding_to or in_reply_to.\n")
	if workflow.Role == "coordinator" && len(workflow.RequiredWork) > 0 {
		text.WriteString("For a new task, actually call workflow_delegate for its required work before reporting that work is underway. This application-managed delegation is allowed even when provider-internal subagents are disabled.\n")
	}
	text.WriteString("When waiting for accepted work or a requested response, finish the turn briefly only after the actual tool calls have returned receipts. The orchestrator sends result notifications and peer messages to resume you. Avoid repeated workflow_status polling. Keep outputs concise and ")

	text.WriteString("stay within the scope of the declared roles.")

	return text.String()
}
