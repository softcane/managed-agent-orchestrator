package workflow

import (
	"strings"
	"testing"
)

func TestNotificationCannotSatisfyResponse(t *testing.T) {
	t.Parallel()
	r := causalRecord()
	r.CompletedRevision = 0
	e := Engine{}
	_, _, err := e.message(&r, r.Members[0], "peer-notification",
		`{"member_id":"worker","text":"Use the updated figure.","expect_response":false}`)
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Deliveries) != 1 {
		t.Fatal("expected one peer delivery")
	}
	delivery := &r.Deliveries[0]
	if delivery.RequiresResponse || r.Members[1].AwaitingResponse ||
		!strings.HasPrefix(delivery.Message.Text, "Application message ID: "+delivery.ID+"\nResponse required: no\n") ||
		!strings.HasSuffix(delivery.Message.Text, "Use the updated figure.") {
		t.Fatal("notification did not identify itself as information only")
	}
	delivery.Confirmed = true
	if err := validateResponses(r, "worker", []string{delivery.ID}); err == nil {
		t.Fatal("confirmed notification was accepted in responding_to")
	}
	err = validateResponses(r, "worker", []string{strings.Repeat("a", 64)})
	if err == nil || !strings.Contains(err.Error(), "transport marker") {
		t.Fatal("unknown provider fingerprint did not yield repair guidance")
	}
}
