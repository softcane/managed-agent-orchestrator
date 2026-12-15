package temporalstate

import (
	"testing"
	"time"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/workflow"
)

func TestMessageDispatchLedgerRequiresSavedProof(t *testing.T) {
	t.Parallel()
	delivery := func(attempted bool, dispatches, proofs int64) workflow.Record {
		return workflow.Record{
			Workflow: task.Workflow{ContractVersion: task.DeadlineContract},
			Deliveries: []workflow.Delivery{{ID: "message", RecipientExecutionID: "worker-execution",
				Attempted: attempted, Dispatches: dispatches, NotDispatched: proofs}},
		}
	}
	fresh := delivery(false, 0, 0)
	dispatched := delivery(true, 1, 0)
	proved := delivery(true, 1, 1)
	retry := delivery(true, 2, 1)
	legacy := delivery(true, 0, 0)
	for _, tc := range []struct {
		name      string
		from, to  workflow.Record
		permitted bool
	}{
		{name: "first dispatch", from: fresh, to: dispatched, permitted: true},
		{name: "proof", from: dispatched, to: proved, permitted: true},
		{name: "retry", from: proved, to: retry, permitted: true},
		{name: "retry ambiguous", from: dispatched, to: delivery(true, 2, 0)},
		{name: "unfenced proof", from: fresh, to: proved},
		{name: "infer proof for legacy attempt", from: legacy, to: proved},
		{name: "retry legacy attempt", from: legacy, to: dispatched},
		{name: "clear proof", from: proved, to: dispatched},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := preservesWorkflowGraph(tc.from, tc.to); got != tc.permitted {
				t.Fatalf("allowed %t, want %t", got, tc.permitted)
			}
		})
	}
	now := time.Now()
	if newGraphWorkAllowed(proved, retry, now) {
		t.Fatal("retry allowed after deadline")
	}
	if !newGraphWorkAllowed(dispatched, proved, now) {
		t.Fatal("dispatch proof blocked after deadline")
	}
}
