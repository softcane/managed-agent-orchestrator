package workflow

import (
	"errors"
)

func validateResponses(r Record, recipient string, ids []string) error {
	current, ok := member(r, recipient)
	seen := map[string]bool{}
	for _, id := range ids {
		if seen[id] {
			return errors.New("duplicate responding_to message")
		}
		seen[id] = true
		found := false
		for _, delivery := range r.Deliveries {
			// A reply must not disclose whether an inaccessible message exists.
			if delivery.ID != id || !ok || delivery.RecipientID != recipient || !current.permitsDelivery(delivery) {
				continue
			}
			if delivery.SupersededBy != "" || !delivery.RequiresResponse || !DeliveryReceived(r, delivery) {
				return errors.New("use only the Application message ID of a message received through confirmed native delivery or an acknowledged workflow_read_message, with Response required: yes")
			}
			found = true
		}
		if !found {
			return errors.New("unknown application message ID: use an Application message ID marked Response required: yes, not a transport marker; omit response IDs for notifications")
		}
	}
	return nil
}

func respond(r *Record, recipient string, ids []string) {
	for i := range r.Deliveries {
		for _, id := range ids {
			if r.Deliveries[i].ID == id {
				r.Deliveries[i].Responded = true
			}
		}
	}
	pending := false
	for _, delivery := range r.Deliveries {
		if delivery.SupersededBy == "" && delivery.RecipientID == recipient && delivery.RequiresResponse && !delivery.Responded {
			pending = true
		}
	}
	if index := memberIndex(*r, recipient); index >= 0 {
		r.Members[index].AwaitingResponse = pending
	}
}

func applicationMessageText(id, text string, requiresResponse bool) string {
	header := "Application message ID: " + id + "\n"
	if requiresResponse {
		return header + "Response required: yes\nUse this application message ID in workflow_result.responding_to. For a peer request, you can instead reply to its sender with workflow_message.in_reply_to.\n\n" + text
	}
	return header + "Response required: no\nThis notification does not need a reply. Omit its ID from responding_to and in_reply_to.\n\n" + text
}

func unconfirmedInbound(r Record, id string) bool {
	for _, delivery := range r.Deliveries {
		if delivery.SupersededBy == "" && delivery.RecipientID == id && (!DeliveryReceived(r, delivery) || (delivery.RequiresResponse && !delivery.Responded)) {
			return true
		}
	}
	return false
}

func memberRepliesConfirmed(r Record, id string) bool {
	for _, action := range r.Actions {
		if action.MemberID == id && !action.ReplyConfirmed && !action.Retired {
			return false
		}
	}
	return true
}
