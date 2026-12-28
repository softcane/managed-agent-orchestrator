# What happens if a worker crashes at the worst time?

Suppose task A asks Anthropic for work. The provider assigns it, but the
worker dies before saving the reply. Task B needs the same environment.
Can B acquire the queue while A might still own work?

**B must wait.** Closing A or restarting the queue cannot establish what
happened at the provider. The model tracks what the provider actually did
separately from what the orchestrator can see. Let the queue release an
uncertain claim and TLC finds a sequence where both tasks have native work.

[When can we reuse the queue after a crash?](queue-handoff.md) tests a
proposed handoff and explains how a delayed request can still take B's work
after A's session and worker are gone.

## Run the checks

From the repository root, run `make test-formal`. You need the project's Go
toolchain, a C compiler, Java (use JDK 21 or newer), curl and shasum. Make
downloads [TLA+ tools 1.8.0](https://github.com/tlaplus/tlaplus/releases/tag/v1.8.0)
to the ignored bin directory and checks its SHA-256 on every run. The file
name includes the digest because upstream has replaced the release asset.
If verification fails, compare the asset with the upstream release digest
and review the new build before updating the pin. For an
offline run with Go dependencies cached, use an existing copy of the same jar
with `make test-formal TLA_JAR=/absolute/path/to/tla2tools.jar`.

CI runs the formal checks in the Temporal recovery job without provider
credentials or a cluster. Locally, `make test-integration` runs the whole
journey with a real disposable Temporal server and simulated providers and
compute. To reproduce one CI job, use `hack/test-integration.sh recovery`
for crash scenarios or `hack/test-integration.sh tasks` for the other tests
and archive restoration.

## Run and replay the combined failures

[Recovery.tla](Recovery.tla) uses rules from the individual models to
generate seven ordered sequences. The test driver gets one action at a
time. It reads the result from the running service, provider simulator,
Git or Kubernetes. Each step must match before the next action can run.

| What the driver does | What must happen |
|---|---|
| Hide a created session, lose its reply, then restart before or after cancelling. | The provider receives one create. Cancellation waits until the original session becomes visible and can be deleted. |
| Kill the worker process after the simulator assigns Anthropic work but before returning the poll response. | A restarted worker holds the operation. A competing reservation on the same Temporal queue is denied before and after cancellation. Cleanup stops the work but cannot reconstruct the original receipt. |
| Pause, resume and withhold the replacement session reply until cancellation is saved. | The connector stays gated. Cleanup accounts for both sessions. |
| Advance a real Git branch just before or just after approval of the original commit. | The new commit is rejected. The coordinator can still deliver the original approved commit. |
| Stop the service and delete a Pod, restart, then interrupt the connector and recover again. | The replacement stays gated until recovery. The volume identities, unsaved file digest, session and execution must survive. |

The [Temporal fixture](../durablejourney/recovery_test.go) runs the first
four sequences. The competing reservation is a direct update to the real
queue workflow. The [Git](../operationaljourney/repository_test.go) and
[storage](../operationaljourney/storage_test.go) tests run the other three
against the deployed service in a disposable single-node Kind cluster.
All provider endpoints and connectors are fixtures.

Run from the root with the [local development tools](../../docs/developer-onboarding.md#local-development)
installed. Use fresh evidence directories for each run.

```sh
export TEMPORAL_EVIDENCE_DIR="$(mktemp -d)"
export MAO_OPERATIONAL_EVIDENCE="$(mktemp -d)"
make test-formal && make test-integration && make test-operational && make replay-traces
```

For an existing run, point those variables at the two directories printed
by the journeys and run only `make replay-traces`. The CI artifact
`recovery-traces` contains `mao-temporal-evidence` and
`mao-operational-evidence` for this purpose.

Each `trace-*.json` records the action, observed outcome and cumulative
counts relative to the scenario's starting point. The claim test counts
polls. The other scenarios use zero for that field. Only a verified prefix
is saved if a driver fails. Replay regenerates the paths and checks the
complete set of files, event order, result labels and counters. It rejects
missing and extra records. Keep the fixture's JSON field order intact.

Replay checks **29 observations**. It cannot certify events between those
observations, establish who produced the files or prove that the entire
journey passed. Check the original test exit and cleanup records as well.
Temporal history replay separately checks workflow compatibility.

## What we check

A TLA+ model describes the starting facts and the steps that may change them.
TLC explores all reachable states within the listed bounds. The Go tests read
selected facts or decisions from that search and compare them with the code.

| Model | Promise within the model | Go comparison |
|---|---|---|
| [Cancellation](Cancellation.tla) | A cancels with queued work. Can B safely classify a stopped delivery after cleanup? | [Cancellation tests](../../internal/temporalstate/cancellation_formal_test.go) compare receipt issuance and queue release across prior polls, pending intent, cleanup identity and verified closure. |
| [Queue](Queue.tla) | Two executions share one environment. Each may see one empty poll and poll again. An old receipt, crash, late release or history rollover must never free an uncertain owner's queue. | [Queue tests](../../internal/temporalstate/formal_test.go) check the hold, the recovery client's release command and refusal to reuse a prior receipt. The Temporal SDK test environment runs both owners' acquire and release commands from eight reservation states and checks the actual Continue-As-New input. |
| [Session](Session.tla) | One execution can issue at most one create. A lost reply permits lookup. An inconclusive lookup leaves the execution held. | [Engine tests](../../internal/task/formal_test.go) reload the saved phases for both providers, check intent before dispatch and count creates and lookups. |
| [Delivery](Delivery.tla) | Two workers compete for one message to one execution, with up to three saved intents. Only a persisted pre-dispatch failure permits another attempt. | [Ledger tests](../../internal/temporalstate/formal_test.go) check every pair of ten reachable records and challenge the graph validator with unreachable counter values in the same range. |
| [Fallback](Fallback.tla) | A replacement in either provider direction needs the approved destination, a saved checkpoint, verified shutdown, an available attempt, and permission for pending data. Unknown effects prevent replacement, including retired replies and superseded messages from earlier attempts. The model explores policies of two and three attempts and catalog edits after admission. | [Recovery tests](../../internal/workflow/formal_recovery_test.go) round-trip the exported graph through JSON, compare recovery decisions and inspect the replacement binding and checkpoint. |
| [Worker receipts](WorkerReceipt.tla) | Within two worker identities and three sequence numbers, a stopped receipt is terminal. Identity changes and stale updates are rejected. An exact replay and a stop before a running acknowledgement are allowed. | [Receipt tests](../../internal/workflow/formal_recovery_test.go) compare every pair of modeled receipts with the worker transition used by the engine and Temporal. |
| [Authority](Authority.tla) | Only the active, unrevoked generation may receive new authority. Pause, cancellation, expiry, terminal state and cleanup block new grants. | [Authority tests](../../internal/temporalstate/formal_test.go) vary two generations, execution identity and the task gates, including the instant of the deadline. They include deliberately inconsistent inputs such as an old generation still marked unrevoked. |
| [Review](Review.tla) | When review is required, the latest decision for one independently approved candidate must cover the entire delivered commit set. | [Review tests](../../internal/coordination/formal_test.go) call VerifyResult for up to two decisions, three candidates, two reviewer identities and four deliveries, including a changed commit on the same ref. Git readback is simulated. |
| [Workspace](Workspace.tla) | A new Pod must use the same verified volume within three recoveries. A pause must preserve edits detected after shutdown and wait for deletion confirmation on the clean path. | [Workspace tests](../../internal/task/formal_test.go) reload between intent and recovery, vary the volume ID and exercise both Git checks, superseded authority and delayed deletion. |

## How to read the result

- A normal search must finish successfully. A timeout, parse error or
  unexpected violation fails the test. The distinct state count is specific
  to that model. Counts across models do not measure production coverage.
- The tests also run deliberately broken versions. An expected
  counterexample passes only when TLC reports the named violation with the
  right exit status. Inverted claims check that successors can run after a
  handoff, recovered session, safe retry or authorized cross-provider
  replacement, and that a worker can acknowledge a stop before reporting
  that it ran.
- Progress has conditions. A release must eventually get a turn, a recovery
  lookup must run, and a pending deletion needs the finalizer to clear.
  Confirmation after acceptance needs eventual receipt visibility and
  reconciliation. Removing visibility produces an expected counterexample.
  Intentional holds and terminal states can remain idle. General deadlock
  checking is disabled. None of these properties sets a wall-clock bound.

## What remains outside the proof

The seven schedules cover selected interactions. Other interleavings,
arbitrary numbers of workers and the internals of Temporal, Git, Kubernetes
and providers remain outside these checks. We assume durable
writes survive restart, a provider request consumes its permission once,
identity checks are trustworthy and non-dispatch evidence is truthful.
The delivery model includes a negative case showing why false evidence is
dangerous. A valid sequence of counter updates alone cannot establish that
an adapter told the truth.

An already authorized request can complete after cancellation. A replacement
execution can receive a new delivery ID for the same original message.
External effects such as a push or payment need their own deduplication
contract. The models do not judge agent reasoning, validate the content of a
test report, or automatically clear a hold. Permanent storage loss, malicious
infrastructure, inspection purges and detached writes after the final Git
check are outside these bounds.

The fallback comparison exercises saved graph decisions and checkpoint
projection. The model abstracts the authoritative shutdown of the child,
provider calls, and inspection of all data returned by evidence tools.
The worker model starts from already verified receipts. Authentication and
the external worker's actual fencing behavior are outside its bounds.

## Change a protocol

1. Write down the forbidden outcome and which facts the worker can know.
   Keep the hidden provider state separate. Add a step wherever a crash,
   stale observation or competing worker could change the decision.
2. Update the model, its Go comparison and a concrete regression test.
   Include a deliberately broken rule that produces the expected violation.
   Check legal progress as well as forbidden transitions.
3. Run `make test-formal`. If it fails, follow the printed steps from the
   initial state. Decide whether the contract, the model or the Go code is
   wrong before changing expected counts. Run the affected integration journey.

[The test helper](check.go) writes temporary TLC configurations from the
checks named in each Go test. It uses one worker and a fixed seed. The
`formal` build tag keeps Java out of the default Go unit suite.
