package provider

import (
	"context"
	"errors"
	"testing"

	"github.com/softcane/managed-agent-orchestrator/internal/task"
)

type routedRuntime struct {
	task.TeamRuntime
	scope    string
	created  int
	messages int
}

func (r *routedRuntime) ValidateBinding(binding task.Binding) error {
	if binding.RuntimeScope != r.scope {
		return task.ErrInvalid
	}
	return nil
}

func (r *routedRuntime) Verify(_ context.Context, binding task.Binding) (task.Binding, error) {
	binding.RuntimeScope = r.scope
	return binding, nil
}

func (r *routedRuntime) Create(context.Context, task.CreateRequest) (task.Session, error) {
	r.created++
	return task.Session{ID: r.scope}, nil
}

func (r *routedRuntime) SendMessage(context.Context, task.CreateRequest, string, task.Message) error {
	r.messages++
	return nil
}

func TestRegistryRoutesFrozenProviderAccount(t *testing.T) {
	t.Parallel()
	lead := &routedRuntime{scope: "scope-a"}
	analyst := &routedRuntime{scope: "scope-b"}
	other := &routedRuntime{scope: "scope-c"}
	registry, err := New([]Account{
		{Provider: "openai", Name: "research", Runtime: lead},
		{Provider: "anthropic", Name: "research", Runtime: analyst},
		{Provider: "anthropic", Name: "review", Runtime: other},
	})
	if err != nil {
		t.Fatal(err)
	}
	frozen, err := registry.Verify(t.Context(), task.Binding{Provider: "anthropic", Account: "research"})
	if err != nil || frozen.RuntimeScope != analyst.scope {
		t.Fatalf("verify did not freeze the matching account: %v", err)
	}
	req := task.CreateRequest{Workflow: task.Workflow{Binding: frozen}}
	session, err := registry.Create(t.Context(), req)
	if err != nil || session.ID != analyst.scope {
		t.Fatalf("create did not use the matching scope: %v", err)
	}
	if err := registry.SendMessage(t.Context(), req, session.ID, task.Message{ID: "message"}); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []task.Binding{
		{Provider: "openai", Account: "research", RuntimeScope: analyst.scope},
		{Provider: "anthropic", Account: "review", RuntimeScope: analyst.scope},
		{Provider: "anthropic", Account: "unknown", RuntimeScope: analyst.scope},
		{Provider: "anthropic", Account: "research"},
	} {
		req.Workflow.Binding = bad
		if _, err := registry.Create(t.Context(), req); !errors.Is(err, task.ErrInvalid) {
			t.Fatalf("scope/account mismatch was accepted: %+v, %v", bad, err)
		}
	}
	if analyst.created != 1 || analyst.messages != 1 || lead.created+other.created != 0 || lead.messages+other.messages != 0 {
		t.Fatal("a request reached an unintended runtime")
	}
}

type inspectingRuntime struct {
	*routedRuntime
	inspected int
}

func (r *inspectingRuntime) FindClaim(_ context.Context, _ task.Binding, sessionID string) (task.Claim, bool, error) {
	r.inspected++
	return task.Claim{ID: "owned-work", SessionID: sessionID}, true, nil
}

func TestClaimInspectionStaysInFrozenAccountAndNeverFallsBack(t *testing.T) {
	t.Parallel()
	inspector := &inspectingRuntime{routedRuntime: &routedRuntime{scope: "scope-a"}}
	unsupported := &routedRuntime{scope: "scope-b"}
	registry, err := New([]Account{{Provider: "anthropic", Name: "cleanup", Runtime: inspector}, {Provider: "anthropic", Name: "unsupported", Runtime: unsupported}})
	if err != nil {
		t.Fatal(err)
	}
	binding := task.Binding{Provider: "anthropic", Account: "cleanup", RuntimeScope: "scope-a"}
	claim, found, err := registry.FindClaim(t.Context(), binding, "owned-session")
	if err != nil || !found || claim.ID != "owned-work" || claim.SessionID != "owned-session" {
		t.Fatalf("verified inspection was not forwarded: %v", err)
	}
	binding.RuntimeScope = "different-scope"
	if _, _, err := registry.FindClaim(t.Context(), binding, "owned-session"); !errors.Is(err, task.ErrInvalid) {
		t.Fatal("inspection ignored frozen account scope")
	}
	binding = task.Binding{Provider: "anthropic", Account: "unsupported", RuntimeScope: "scope-b"}
	if _, _, err := registry.FindClaim(t.Context(), binding, "owned-session"); !errors.Is(err, task.ErrUnknown) {
		t.Fatal("unsupported inspection did not preserve uncertainty")
	}
	if inspector.inspected != 1 || inspector.created != 0 || unsupported.created != 0 {
		t.Fatal("inspection reached another account or performed native create")
	}
}

type legacyClaimRuntime struct {
	*routedRuntime
	polls int
}

func (r *legacyClaimRuntime) Claim(context.Context, task.Binding) (task.Claim, bool, error) {
	r.polls++
	return task.Claim{}, false, nil
}

type observingRoutedRuntime struct {
	*legacyClaimRuntime
	observations int
}

func (r *observingRoutedRuntime) ObserveClaim(context.Context, task.Binding) (task.Claim, bool, task.PollObservation, error) {
	r.observations++
	return task.Claim{ID: "retired-work", SessionID: "retired-session"}, false, task.PollObservation{Received: true, WorkID: "retired-work", SessionID: "retired-session", State: "stopped", Failure: "unexpected_state", HTTPStatus: 200}, task.ErrUnknown
}

func TestObservedPollRoutingPreservesEvidenceAndLegacyFallback(t *testing.T) {
	t.Parallel()
	observed := &observingRoutedRuntime{legacyClaimRuntime: &legacyClaimRuntime{routedRuntime: &routedRuntime{scope: "scope-a"}}}
	legacy := &legacyClaimRuntime{routedRuntime: &routedRuntime{scope: "scope-b"}}
	registry, err := New([]Account{{Provider: "anthropic", Name: "observed", Runtime: observed}, {Provider: "anthropic", Name: "legacy", Runtime: legacy}})
	if err != nil {
		t.Fatal(err)
	}
	claim, found, evidence, err := registry.ObserveClaim(t.Context(), task.Binding{Provider: "anthropic", Account: "observed", RuntimeScope: "scope-a"})
	if !errors.Is(err, task.ErrUnknown) || found || claim.ID != "retired-work" || evidence.WorkID != claim.ID || evidence.State != "stopped" || evidence.HTTPStatus != 200 {
		t.Fatal("optional poll evidence was discarded by registry")
	}
	_, found, evidence, err = registry.ObserveClaim(t.Context(), task.Binding{Provider: "anthropic", Account: "legacy", RuntimeScope: "scope-b"})
	if err != nil || found || !evidence.ConfirmsEmptyQueue() || legacy.polls != 1 {
		t.Fatal("legacy fallback did not perform exactly one original poll")
	}
	if _, _, _, err := registry.ObserveClaim(t.Context(), task.Binding{Provider: "anthropic", Account: "observed", RuntimeScope: "wrong"}); !errors.Is(err, task.ErrInvalid) {
		t.Fatal("observation bypassed frozen account validation")
	}
	if observed.observations != 1 || observed.polls != 0 {
		t.Fatal("optional observation duplicated a mutating poll")
	}
}

type retiredRoutedRuntime struct {
	*routedRuntime
	policies      int
	verifications int
}

func (r *retiredRoutedRuntime) KnownRetiredClaim(task.Binding, task.PollObservation) bool {
	r.policies++
	return true
}
func (r *retiredRoutedRuntime) VerifyRetiredClaim(context.Context, task.Binding, task.Claim) (bool, error) {
	r.verifications++
	return true, nil
}

func TestRetirementPolicyAndReadbackStayInFrozenRuntime(t *testing.T) {
	t.Parallel()
	native := &retiredRoutedRuntime{routedRuntime: &routedRuntime{scope: "owned-scope"}}
	legacy := &routedRuntime{scope: "legacy-scope"}
	registry, err := New([]Account{{Provider: "anthropic", Name: "owned", Runtime: native}, {Provider: "anthropic", Name: "legacy", Runtime: legacy}})
	if err != nil {
		t.Fatal(err)
	}
	binding := task.Binding{Provider: "anthropic", Account: "owned", RuntimeScope: "owned-scope"}
	if !registry.KnownRetiredClaim(binding, task.PollObservation{}) {
		t.Fatal("configured retirement policy was not forwarded")
	}
	if verified, err := registry.VerifyRetiredClaim(t.Context(), binding, task.Claim{ID: "work", SessionID: "session"}); err != nil || !verified {
		t.Fatal("read-only terminal verification was not forwarded")
	}
	binding.RuntimeScope = "wrong"
	if registry.KnownRetiredClaim(binding, task.PollObservation{}) {
		t.Fatal("retirement policy bypassed frozen runtime scope")
	}
	if _, err := registry.VerifyRetiredClaim(t.Context(), binding, task.Claim{}); !errors.Is(err, task.ErrInvalid) {
		t.Fatal("terminal readback bypassed frozen runtime scope")
	}
	binding = task.Binding{Provider: "anthropic", Account: "legacy", RuntimeScope: "legacy-scope"}
	if registry.KnownRetiredClaim(binding, task.PollObservation{}) {
		t.Fatal("unsupported runtime implicitly authorized retirement")
	}
	if _, err := registry.VerifyRetiredClaim(t.Context(), binding, task.Claim{}); !errors.Is(err, task.ErrUnknown) {
		t.Fatal("unsupported verifier did not retain uncertainty")
	}
	if native.policies != 1 || native.verifications != 1 || native.created != 0 || legacy.created != 0 {
		t.Fatal("retirement readback reached another runtime or mutated native state")
	}
}
