# Implementation prompt for Astra

Implement the complete breaking rewrite in this checkout of
`managed-agent-orchestrator`. You are Astra, the lead engineer. Use multiple
Sol subagents for substantial work. Own the architecture, integration, review
and final verification yourself. Start with [AGENTS.md](../AGENTS.md),
[the decision record](product-direction.md), the current code, the
[HTTP contract](../api/openapi.yaml) and [formal protocols](../test/formal/README.md).
Check the working tree first. Preserve existing edits and untracked files,
including these instructions. Work in this repository only.

## Authority and scope

- Implement D1–D14. The user authorizes breaking changes directly in
  `v1alpha1` for fresh installations. Rewrite or delete obsolete code.
  Do not build a migration, compatibility layer, parallel version or old
  history reader. Preserve restart and recovery guarantees within the new build.
- Keep Temporal, Kubernetes and the HTTP task interface. Keep reusable
  provider resources under customer control. No new service, application
  database or built-in caller authentication.
- State consequential assumptions, alternatives, tradeoffs and chosen
  defaults in plain English before editing. Carry on with implementation.
  Make routine design decisions yourself and document them. The review
  already authorized the rewrite. Do not stop at a plan.
- Use disposable local infrastructure and simulated providers. No live
  provider calls, paid inference, real provider credentials, shared cluster
  changes, commits, pushes, PRs or publishing. Do not expose secrets or raw
  provider errors. Clean up only resources created by this run.

## Skills

Read and apply the installed skills for each workstream. Pass the applicable
requirements to every Sol agent. Use `architect` for the cross-package design,
`golang-how-to` and `go-style-verify` for Go, `kubernetes-api-design` for the
catalog and `kubernetes-workload-verify` for deployment work. Use
`kubernetes-controller-verify` where controller logic changes. Use
`technical-writing` for user-facing guides. Keep global skills outside the repo.

Use the repository's [temporal-developer](../.agents/skills/temporal-developer/SKILL.md)
including the relevant core and Go SDK references. Apply
[verify-durable-orchestrator](../.agents/skills/verify-durable-orchestrator/SKILL.md)
to the final implementation. Check the actual code and tests behind each claim.

## Run the team

1. List available models. Prefer `gpt-6.2-sol` or the available Sol successor.
   Spawn multiple Sol agents with explicit model selection and fresh context
   (`fork_turns="none"` where required). Give each the repo path, decision
   file, scope, interfaces, test obligations and exclusions. If Sol is
   unavailable, disclose that and continue the work you can do yourself.
2. Before parallel edits, define the shared contracts for Profile resolution,
   session operations, compute ownership, attempt identity, checkpoint access,
   recovery policy and verified shutdown. Publish a file ownership list to
   the agents. Assign each file one writer at a time, including tests and
   generated files. Use waves if slots or dependencies require it.
3. Use this starting division. Adjust it after inspecting the checkout.

| Owner | Scope |
| --- | --- |
| Astra | Shared contracts, task engine, workflow and Temporal state, HTTP/OpenAPI, dependency wiring, cross-package changes and integration |
| Sol 1 | API types, generated CRDs, catalog resolution, API server tests and catalog fixtures |
| Sol 2 | OpenAI, Anthropic and registry adapters, capability checks and adapter tests |
| Sol 3 | Compute and workspace implementations, external worker handoff and tests. Exclude Sol 1's catalog files |
| Sol 4 | Helm, manifests, RBAC, preflight, installers, packaging and chart tests. Exclude generated CRDs |
| Sol 5 | Simulator fixtures, durable and operational journeys, failure injection and evidence checks |
| Sol 6 | Formal models, Go comparisons and negative controls in specifically assigned test files |

4. Require each agent to report changed files, exact checks, unresolved risks
   and assumptions. Review every diff centrally. Reassign an available Sol
   for independent read-only review of the integrated failure paths. Resolve
   findings and rerun affected checks. Update examples, README, developer
   guides and the decision record to match what actually works.

## Delivery order and acceptance

1. Separate provider sessions, optional capabilities and compute ownership.
   Prove a hosted-only install works with no Agent Sandbox controller or
   sandbox privileges. Preserve the existing managed Sandbox journey.
2. Ship only Profile and WorkflowTemplate as orchestrator CRDs. Remove both
   wrapper types, stale generated manifests, lookups, RBAC and examples.
   Keep provider-native environment identities and pool protections. Verify
   schema rejection, frozen settings, queue aliases, standby selection,
   restart, pool exhaustion and cleanup.
3. Implement portable checkpoints and explicit fallback and data permissions
   for coordinators and workers. Test OpenAI to Claude and Claude to OpenAI
   with real Temporal and simulators. Verify one task, distinct attempts,
   preserved work, original deadline, authorized reads and no duplicate
   external actions. Capture what the destination actually received.
4. Inject lost create and claim replies, stale workers, cancellation during
   recovery, uncertain shutdown, changed Profiles, forbidden data, disabled
   fallback and exhausted limits. Assert no unauthorized dispatch or data
   access. Check indirect reads, messages and Git access too.
5. Implement customer-managed compute through a concrete external worker
   contract and exercise it end to end with a separate simulated worker.
   Prove single ownership, restart, cancellation, stale acknowledgements
   and safe holds. Never silently substitute our Sandbox. Evaluate Gemini
   against the resulting contract using official documentation. Report gaps
   and keep unsupported features disabled.

## Verification and handoff

Run the current equivalents of these checks from the repository root.
Inspect the Makefile and [CI](../.github/workflows/ci.yml) first. Set
`KUBEBUILDER_ASSETS` for a disposable API server. Set
`TEMPORAL_EVIDENCE_DIR` and `MAO_OPERATIONAL_EVIDENCE` to separate fresh
directories outside the checkout for the two journeys and trace replay.
Keep fixtures reproducible from a clean
checkout. Preserve unrelated local files, including ignored diagnostics.

```sh
make generate
make fmt build vet test lint
make test-api
make test-formal
make test-integration
make test-chart
make test-e2e
make test-operational
make replay-traces
make test-chart-install
git diff --check
```

Follow CI for local packaging, archive validation and chart installation.
Verify regeneration is repeatable.
Run the hosted-only and external-worker journeys even if they require new
test targets. Keep the models, Go checks and fault tests aligned. Do not
weaken tests to get a pass. Diagnose failures and finish all unblocked work.

Give the user a short plain-English report of what changed, key decisions,
how to run one example, tests passed, failed or skipped, remaining risks and
cleanup. Separate local simulation, real Temporal, disposable Kubernetes and
unverified provider behavior. Do not claim live qualification.
