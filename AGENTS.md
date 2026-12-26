# Working on the orchestrator

Read the current code and API contract before changing behavior. This repository owns tasks, provider sessions,
Anthropic work claims, saved results, and requests for dedicated sandbox compute.
Reusable provider resources are provisioned outside this repository. The orchestrator
uses native IDs and creates configured Agent Sandbox compute directly.

Use the globally installed `golang-how-to` skill for Go work and
`go-style-verify` before finishing Go changes. Use
`.agents/skills/temporal-developer/SKILL.md` for Temporal work, including its Go SDK
references. Keep general Go skills installed globally rather than copied into this
repository. Follow Kubernetes API conventions: namespaced declarative specs,
structural schemas, explicit validation, standard metadata, and conditions with
observedGeneration where status is exposed.

Persist intent before external mutations. Never blindly retry an ambiguous provider
create or work claim. Preserve identities across restarts. Never log or expose provider
credentials, work secrets, database URLs, or raw provider errors.

Run formatting, go vet, race-enabled unit tests, lint, and the disposable Temporal
integration journey. For changes to the protocols in `test/formal/README.md`,
run `make test-formal` and keep the model and Go comparison aligned with the
intended contract. The orchestrator has no application PostgreSQL dependency or
built-in caller authentication; deployments supply their own access control.
Automated tests default to simulators. Live execution requires
an explicit user request; this file does not authorize one. For an authorized live run,
load only its designated local credentials and IDs, honor its model and run limits,
preserve reusable resources, and verify cleanup. Never print credential values.

Subagents own disjoint paths. Preserve pre-existing uncommitted changes in both repos.
