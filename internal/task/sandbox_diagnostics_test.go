package task

import (
	"context"
	"testing"
)

type observedCompute struct {
	testCompute
	observation SandboxObservation
	err         error
}

func (c *observedCompute) Ensure(context.Context, Record) (SandboxObservation, error) {
	return c.observation, c.err
}

func TestLaunchPersistsSandboxFailureWithoutChangingExecutionAuthority(t *testing.T) {
	record := executionRecord()
	record.State = Launching
	record.Workflow.Binding = Binding{Provider: "openai", Mode: OrchestratorManaged}
	record.ComputeAttempted = true
	store := &testStore{record: record}
	compute := &observedCompute{observation: SandboxObservation{
		Name: "sandbox", UID: "sandbox-uid", Issue: SandboxImagePullFailed,
	}}
	runtime := &testRuntime{}
	engine, err := NewEngine(store, runtime, compute)
	if err != nil {
		t.Fatal(err)
	}
	advance := func() {
		t.Helper()
		if err := engine.AdvanceTemporal(t.Context(), record.Namespace, record.ID); err != nil {
			t.Fatal(err)
		}
	}

	advance()
	got := store.record
	if got.Reason != "sandbox_image_pull_failed" || got.State != Launching || got.RuntimeConnected ||
		got.RuntimeTerminal || got.StopRequested || got.SandboxUID != "sandbox-uid" || got.SessionID != record.SessionID {
		t.Fatalf("sandbox issue changed the attempt lifecycle: %+v", got)
	}

	compute.observation.Issue = 0
	compute.observation.Ready = true
	advance()
	got = store.record
	if got.Reason != "waiting_for_provider_connection" || got.State != Running || got.RuntimeConnected ||
		got.SandboxUID != "sandbox-uid" || runtime.creates != 0 || runtime.closes != 0 {
		t.Fatalf("readiness changed native execution authority: %+v", got)
	}
}

func TestProviderConnectionClearsOnlyConnectionWait(t *testing.T) {
	tests := []struct {
		name       string
		reason     string
		connected  bool
		failed     bool
		wantReason string
	}{
		{name: "first connection", reason: "waiting_for_provider_connection"},
		{name: "previously persisted connection", reason: "waiting_for_provider_connection", connected: true},
		{name: "unrelated reason", reason: "sandbox_image_pull_failed", wantReason: "sandbox_image_pull_failed"},
		{name: "terminal observation", reason: "waiting_for_provider_connection", failed: true, wantReason: "provider_session_terminal"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			record := executionRecord()
			record.Reason = tt.reason
			record.RuntimeConnected = tt.connected
			store := &testStore{record: record}
			runtime := &testRuntime{observation: Observation{Connected: true, Failed: tt.failed}}

			step(t, store, runtime, &testCompute{})
			if !store.record.RuntimeConnected || store.record.Reason != tt.wantReason || store.record.RuntimeTerminal != tt.failed {
				t.Fatalf("connection status = %t, terminal = %t, reason = %q", store.record.RuntimeConnected, store.record.RuntimeTerminal, store.record.Reason)
			}
		})
	}
}

func TestLaunchingWithMissingClaimSecretHoldsBeforeAcknowledgementOrCompute(t *testing.T) {
	record := executionRecord()
	record.State = Launching
	record.Workflow.Binding.Mode = OrchestratorManaged
	record.Claim.Secret = ""
	store := &testStore{record: record}
	runtime := &inspectionRuntime{testRuntime: &testRuntime{}}
	engine, err := NewEngine(store, runtime, &testCompute{})
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.AdvanceTemporal(t.Context(), record.Namespace, record.ID); err != nil {
		t.Fatal(err)
	}

	got := store.record
	if got.State != Held || got.Reason != "sandbox_claim_secret_missing" || got.ComputeAttempted || got.ClaimAcknowledged ||
		got.SessionID != record.SessionID || got.Claim != record.Claim {
		t.Fatalf("incorrect launch state %s with reason %q", got.State, got.Reason)
	}
	if runtime.acknowledgements != 0 || runtime.claims != 0 || runtime.inspections != 0 {
		t.Fatal("lost original claim secret dispatched provider work")
	}
}
