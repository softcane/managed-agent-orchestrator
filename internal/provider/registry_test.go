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
	found    int
	closed   int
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

func (r *routedRuntime) Find(context.Context, task.CreateRequest) (task.Session, bool, error) {
	r.found++
	return task.Session{ID: r.scope}, true, nil
}

func (r *routedRuntime) Close(context.Context, task.CreateRequest, string) error {
	r.closed++
	return nil
}

func (r *routedRuntime) SendMessage(context.Context, task.CreateRequest, string, task.Message) error {
	r.messages++
	return nil
}

func TestRegistryRoutesFrozenProviderAccount(t *testing.T) {
	t.Parallel()
	lead := &routedRuntime{scope: "scope-a"}
	analyst := &declaringRuntime{routedRuntime: &routedRuntime{scope: "scope-b"}, capabilities: task.Capabilities{Cancellation: true, Recovery: true}}
	other := &routedRuntime{scope: "scope-c"}
	registry, err := New([]Account{
		{Provider: "openai", Name: "research", Runtime: lead},
		{Provider: "anthropic", Name: "research", Runtime: analyst},
		{Provider: "anthropic", Name: "review", Runtime: other},
	})
	if err != nil {
		t.Fatal(err)
	}
	frozen, err := registry.Verify(t.Context(), task.Binding{Mode: task.ProviderHosted, Provider: "anthropic", Account: "research"})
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
	*queueRoutedRuntime
	inspected int
}

func (r *inspectingRuntime) FindClaim(_ context.Context, _ task.Binding, sessionID string) (task.Claim, bool, error) {
	r.inspected++
	return task.Claim{ID: "owned-work", SessionID: sessionID}, true, nil
}

func TestClaimInspectionStaysInFrozenAccountAndNeverFallsBack(t *testing.T) {
	t.Parallel()
	inspector := &inspectingRuntime{queueRoutedRuntime: &queueRoutedRuntime{routedRuntime: &routedRuntime{scope: "scope-a"}}}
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

type queueRoutedRuntime struct {
	*routedRuntime
	observations int
}

func (*queueRoutedRuntime) Capabilities(task.Binding) task.Capabilities {
	return task.Capabilities{Queue: true}
}

func (r *queueRoutedRuntime) ObserveClaim(context.Context, task.Binding) (task.Claim, bool, task.PollObservation, error) {
	r.observations++
	return task.Claim{ID: "retired-work", SessionID: "retired-session"}, false, task.PollObservation{Received: true, WorkID: "retired-work", SessionID: "retired-session", State: "stopped", Failure: "unexpected_state", HTTPStatus: 200}, task.ErrUnknown
}

func (*queueRoutedRuntime) Acknowledge(context.Context, task.Binding, task.Claim) error {
	return nil
}

func (*queueRoutedRuntime) StopWork(context.Context, task.Binding, task.Claim) error {
	return nil
}

func TestObservedPollRoutingPreservesEvidence(t *testing.T) {
	t.Parallel()
	observed := &queueRoutedRuntime{routedRuntime: &routedRuntime{scope: "scope-a"}}
	registry, err := New([]Account{{Provider: "anthropic", Name: "observed", Runtime: observed}})
	if err != nil {
		t.Fatal(err)
	}
	claim, found, evidence, err := registry.ObserveClaim(t.Context(), task.Binding{Provider: "anthropic", Account: "observed", RuntimeScope: "scope-a"})
	if !errors.Is(err, task.ErrUnknown) || found || claim.ID != "retired-work" || evidence.WorkID != claim.ID || evidence.State != "stopped" || evidence.HTTPStatus != 200 {
		t.Fatal("poll evidence was discarded by registry")
	}
	if _, _, _, err := registry.ObserveClaim(t.Context(), task.Binding{Provider: "anthropic", Account: "observed", RuntimeScope: "wrong"}); !errors.Is(err, task.ErrInvalid) {
		t.Fatal("observation bypassed frozen account validation")
	}
	if observed.observations != 1 {
		t.Fatal("observation duplicated a mutating poll")
	}
}

type retiredRoutedRuntime struct {
	*queueRoutedRuntime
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
	native := &retiredRoutedRuntime{queueRoutedRuntime: &queueRoutedRuntime{routedRuntime: &routedRuntime{scope: "owned-scope"}}}
	unsupported := &routedRuntime{scope: "unsupported-scope"}
	registry, err := New([]Account{{Provider: "anthropic", Name: "owned", Runtime: native}, {Provider: "anthropic", Name: "unsupported", Runtime: unsupported}})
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
	binding = task.Binding{Provider: "anthropic", Account: "unsupported", RuntimeScope: "unsupported-scope"}
	if registry.KnownRetiredClaim(binding, task.PollObservation{}) {
		t.Fatal("unsupported runtime implicitly authorized retirement")
	}
	if _, err := registry.VerifyRetiredClaim(t.Context(), binding, task.Claim{}); !errors.Is(err, task.ErrUnknown) {
		t.Fatal("unsupported verifier did not retain uncertainty")
	}
	if native.policies != 1 || native.verifications != 1 || native.created != 0 || unsupported.created != 0 {
		t.Fatal("retirement readback reached another runtime or mutated native state")
	}
}

type declaringRuntime struct {
	*routedRuntime
	capabilities task.Capabilities
}

func (r *declaringRuntime) Capabilities(task.Binding) task.Capabilities {
	return r.capabilities
}

func TestCapabilitiesRequireExplicitFrozenSupport(t *testing.T) {
	t.Parallel()
	session := &declaringRuntime{
		routedRuntime: &routedRuntime{scope: "session-scope"},
		capabilities:  task.Capabilities{Queue: true, Cancellation: true, Recovery: true},
	}
	hiddenQueue := &queueRoutedRuntime{routedRuntime: &routedRuntime{scope: "hidden-scope"}}
	undeclared := struct {
		*routedRuntime
		task.QueueRuntime
	}{routedRuntime: hiddenQueue.routedRuntime, QueueRuntime: hiddenQueue}
	registry, err := New([]Account{
		{Provider: "simulated", Name: "session", Runtime: session},
		{Provider: "simulated", Name: "undeclared", Runtime: undeclared},
	})
	if err != nil {
		t.Fatal(err)
	}

	binding := task.Binding{Provider: "simulated", Account: "session", RuntimeScope: "session-scope"}
	if got := registry.Capabilities(binding); got != (task.Capabilities{Cancellation: true, Recovery: true}) {
		t.Fatalf("unexpected session capabilities: %+v", got)
	}
	req := task.CreateRequest{Workflow: task.Workflow{Binding: binding}}
	if _, found, err := registry.Find(t.Context(), req); err != nil || !found {
		t.Fatalf("declared recovery did not reach its account: found=%t err=%v", found, err)
	}
	if err := registry.Close(t.Context(), req, "session"); err != nil {
		t.Fatalf("declared cancellation did not reach its account: %v", err)
	}
	if _, _, _, err := registry.ObserveClaim(t.Context(), binding); err == nil {
		t.Fatal("adapter without the queue operations entered the queue path")
	}

	for _, invalid := range []task.Binding{
		{Provider: "simulated", Account: "undeclared", RuntimeScope: "hidden-scope"},
		{Provider: "simulated", Account: "session", RuntimeScope: "wrong-scope"},
		{Provider: "simulated", Account: "unknown", RuntimeScope: "session-scope"},
	} {
		if got := registry.Capabilities(invalid); got != (task.Capabilities{}) {
			t.Fatalf("unverified account exposed capabilities: %+v", got)
		}
		req.Workflow.Binding = invalid
		if _, _, err := registry.Find(t.Context(), req); err == nil {
			t.Fatal("unsupported recovery reached a provider")
		}
		if err := registry.Close(t.Context(), req, "session"); err == nil {
			t.Fatal("unsupported cancellation reached a provider")
		}
		if _, _, _, err := registry.ObserveClaim(t.Context(), invalid); err == nil {
			t.Fatal("unsupported queue reached a provider")
		}
	}
	if session.found != 1 || session.closed != 1 || hiddenQueue.found != 0 ||
		hiddenQueue.closed != 0 || hiddenQueue.observations != 0 {
		t.Fatal("unsupported or mismatched capabilities dispatched a provider operation")
	}
}

func TestUnverifiedLifecycleCannotStartSession(t *testing.T) {
	r := &declaringRuntime{routedRuntime: &routedRuntime{scope: "scope"}}
	registry, err := New([]Account{{Provider: "example", Name: "account", Runtime: r}})
	if err != nil {
		t.Fatal(err)
	}
	b := task.Binding{Provider: "example", Account: "account", RuntimeScope: "scope", Mode: task.ProviderHosted}
	for _, caps := range []task.Capabilities{{}, {Recovery: true}, {Cancellation: true}, {Cancellation: true, Recovery: true}} {
		r.capabilities = caps
		if caps.Recovery && caps.Cancellation {
			b.Mode = task.CustomerManaged
		}
		if _, err := registry.Verify(t.Context(), b); !errors.Is(err, task.ErrInvalid) {
			t.Fatalf("verified unsupported lifecycle %+v", caps)
		}
		if _, err := registry.Create(t.Context(), task.CreateRequest{Workflow: task.Workflow{Binding: b}}); !errors.Is(err, task.ErrInvalid) {
			t.Fatalf("allowed start %+v", caps)
		}
	}
	if r.created != 0 {
		t.Fatal("created session before capability check")
	}
}
