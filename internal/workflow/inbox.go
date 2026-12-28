package workflow

import (
	"errors"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

type messageReadInput struct {
	MessageID string `json:"message_id"`
}

type messageReadView struct {
	MessageID        string `json:"message_id"`
	SenderID         string `json:"sender_id"`
	RecipientID      string `json:"recipient_id"`
	Text             string `json:"text"`
	RequiresResponse bool   `json:"requires_response"`
	SupersededBy     string `json:"superseded_by,omitempty"`
}

func messageView(d Delivery) messageReadView {
	return messageReadView{MessageID: d.ID, SenderID: d.SenderID, RecipientID: d.RecipientID, Text: d.Message.Text, RequiresResponse: d.RequiresResponse, SupersededBy: d.SupersededBy}
}

func readMessage(r Record, m Member, args string) (string, *Result, error) {
	var input messageReadInput
	if err := decode(args, &input); err != nil {
		return "", nil, err
	}
	current, found := member(r, m.ID)
	if !found || current.ExecutionID != m.ExecutionID {
		return "", nil, task.ErrConflict
	}
	for _, d := range r.Deliveries {
		if d.ID == input.MessageID && d.RecipientID == m.ID && current.permitsDelivery(d) {
			return encode(messageView(d)), nil, nil
		}
	}
	return "", nil, errors.New("message is not available to this member in this task")
}

// DeliveryReceived derives receipt from native delivery or an acknowledged
// recipient-only inbox read. It never changes native confirmation or uncertainty.
func DeliveryReceived(r Record, d Delivery) bool {
	if d.Confirmed {
		return true
	}
	if d.SupersededBy != "" {
		return false
	}
	recipient, found := member(r, d.RecipientID)
	if !found {
		return false
	}
	for _, a := range r.Actions {
		if a.MemberID != d.RecipientID || a.Reply.Call.Name != "workflow_read_message" || a.Reply.IsError || !a.ReplyConfirmed || a.Retired || a.Held || !readExecutionKnown(recipient, a.ExecutionID) {
			continue
		}
		var input messageReadInput
		if decode(a.Reply.Call.Arguments, &input) != nil || input.MessageID != d.ID {
			continue
		}
		var received messageReadView
		if decode(a.Reply.Content, &received) != nil {
			continue
		}
		expected := messageView(d)
		// Supersession is transport lifecycle metadata, not part of the
		// immutable content proven by this acknowledged read.
		received.SupersededBy = ""
		expected.SupersededBy = ""
		if received == expected {
			return true
		}
	}
	return false
}

func readExecutionKnown(m Member, executionID string) bool {
	if m.ExecutionID == executionID {
		return true
	}
	if executionID == "" {
		return false
	}
	for _, prior := range m.PriorExecutions {
		if prior.ID == executionID {
			return true
		}
	}
	return false
}
