package task

import "testing"

func TestReceivedOwnedClaimRequiresOriginalMatchingResponse(t *testing.T) {
	t.Parallel()
	base := PollObservation{Received: true, HTTPStatus: 200, WorkID: "work", SessionID: "session", EnvironmentID: "env", State: "active", Failure: "already_acknowledged"}
	for _, tt := range []struct {
		name   string
		change func(*PollObservation)
		want   bool
	}{
		{name: "observed rejected owned item", want: true},
		{name: "lost response", change: func(o *PollObservation) { o.Received = false }},
		{name: "foreign session", change: func(o *PollObservation) { o.SessionID = "other" }},
		{name: "foreign queue", change: func(o *PollObservation) { o.EnvironmentID = "other" }},
		{name: "unknown state", change: func(o *PollObservation) { o.State = "" }},
		{name: "HTTP failure", change: func(o *PollObservation) { o.HTTPStatus = 503 }},
		{name: "untrusted identity", change: func(o *PollObservation) { o.Failure = "invalid_identity" }},
		{name: "malformed identity", change: func(o *PollObservation) { o.WorkID = "../work" }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			o := base
			if tt.change != nil {
				tt.change(&o)
			}
			r := Record{SessionID: "session", Workflow: Workflow{Binding: Binding{EnvironmentID: "env"}}, ClaimObservation: &o}
			if ReceivedOwnedClaim(r) != tt.want {
				t.Fatal("incorrect poll settlement classification")
			}
		})
	}
	r := Record{SessionID: "session", Claim: Claim{ID: "work", SessionID: "session"}, Workflow: Workflow{Binding: Binding{EnvironmentID: "env"}}}
	if ReceivedOwnedClaim(r) {
		t.Fatal("cleanup-discovered identity was mistaken for original poll evidence")
	}
	r.ClaimObservation = &base
	r.Claim.ID = "different"
	if ReceivedOwnedClaim(r) {
		t.Fatal("conflicting saved identity was ignored")
	}
}
