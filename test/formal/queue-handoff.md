# When can we reuse a queue after a crash?

**Keep the reservation when a poll reply is missing.** If another task must
start, admit it on a separately provisioned Anthropic environment. Check
the actual environment ID. A new profile pointing at the old ID reaches the
same queue. Leave the first task and its frozen configuration intact.

## Why a clean shutdown can still leave a risk

A poll asks for work from an environment. It does not name a session.
Anthropic can queue A's work as soon as the session is created.
[Poll for Work](https://platform.claude.com/docs/en/api/http/beta/environments/work/poll)
describes the request and when work is queued. The
[list](https://platform.claude.com/docs/en/api/http/beta/environments/work/list)
and [get](https://platform.claude.com/docs/en/api/http/beta/environments/work/retrieve)
responses identify work items. I found no documented way to use them to
recover which item a particular lost poll received.

Consider two histories. Both leave the same durable intent and no reply.

| What happened before recovery | What cleanup can see |
|---|---|
| A's request took item A. The response was lost. | The work item for A exists. |
| A's request was delayed before the queue processed it. | The work item for A still exists. |

In either history we can stop A's work, confirm its session is absent and
confirm its worker is gone. In the second history, reopening the queue now
lets the delayed request take B's newly queued item. This could delay B.
It does not show that the old worker ran B's tools.

New polls set a 36,500-day minimum age for reclaiming unacknowledged **items**.
Fresh queued items can still be delivered. The threshold gives no deadline
for a request delayed before processing.
The API's optional worker ID is documented for metrics. A forced stop can
also mark a work item stopped before a running tool call ends.
[Anthropic's operations guide](https://platform.claude.com/docs/en/managed-agents/self-hosted-sandboxes-operations)
explains the distinction.

## What to do with the old queue

| Evidence | Decision |
|---|---|
| The task durably recorded its own original matching poll result. | Use the existing lifecycle. On verified closure with no retained native work, release for that exact owner. |
| A current poll intent has no matching reply, even if cleanup found the item or a previous poll was empty. | Keep the hold. Do not retry the poll, reset the queue workflow or manufacture a receipt. |
| An independent receiver saved the exact reply before it was lost to the orchestrator. | Proposed future path below. The current service has no such receiver. |
| The original result is permanently unknowable. | Leave this queue quarantined. Keep new admissions available through another native environment. |

[FindClaim](../../internal/anthropic/work.go) supplies cleanup identity.
[queueHeld](../../internal/temporalstate/execution_validation.go) intentionally
requires stronger evidence. Existing retirement receipts support classifying
a *received* stale item. They cannot reconstruct a response that was never
recorded. The queue is a Temporal reservation owned by this service.

## Cancellation before a poll

A can cancel after session creation and before sending a poll. Cleanup can
then discover and persist A’s work ID and matching session, stop the work
and confirm shutdown. A verified closure with no retained resources can
supply a retirement receipt for that exact item. If B later receives it
stopped, the ordinary cross-task checks still require matching queue
authority, work and session, plus independent terminal readback.

Earlier polls must have returned empty or delivered an item already
classified as retired. Any outstanding intent blocks this path. After a
session creation attempt, a missing work identity or a
historical closure lacking the verification marker keeps the reservation
and supplies no cleanup receipt.

[Cancellation.tla](Cancellation.tla) checks release and receipt issuance
separately. The [Go test](../../internal/temporalstate/cancellation_formal_test.go)
compares 54 visible combinations. TLC also tracks whether a request with
a missing reply is pending or finished. Ignoring the intent or reusing an
earlier empty result lets that request take B’s work. Accepting a foreign
session or skipping shutdown verification violates receipt binding.
Releasing on closure alone can free an owner with missing work identity. A
positive witness reaches delivery of A’s stopped item after release. The
model abstracts the provider checks behind the saved verification marker.

## Proposed recovery for future polls

1. Before dispatch, persist a unique poll identity with the execution,
   queue owner, namespace, authority scope, native environment and expected
   session. One component owns dispatch. No retry by a proxy or second
   worker on a timeout.
2. Have a separate receiver durably record the exact original response
   before handing it to the worker. Bind the work ID to that poll and
   session. Keep any launch secret out of the release record. If the
   receiver dies before recording the response, uncertainty remains.
3. On cancellation, revoke new work and verify the exact work is stopped,
   the owned session is absent and the worker cannot continue. A missing
   work item, an unavailable read, inspection retention, conflicting IDs
   or a missing original receipt blocks this proposed path.
4. Save the verified disposition before requesting release. Recheck
   ownership, execution revision and authority when committing. The queue
   must retire only the original owner. Replaying a lost release reply
   must leave any successor untouched. Never turn cleanup into launch
   permission or a new poll.

The receiver narrows the failure window. It cannot retroactively repair
a historical lost reply. Another option would be a provider guarantee
that the specific old request was completed or cancelled and can never
consume future work. That needs a documented contract before relying on it.

## What the checks establish

[QueueHandoff.tla](QueueHandoff.tla) models one request, two tasks and a
separate standby. It distinguishes the hidden request state from the evidence
available to the release decision. Its 90 reachable states passed the safety
checks. With fair scheduling after verification, an exact receipt eventually
permits release. With a standby available, B can proceed even without a
receipt. Requiring the old queue to *always* reopen failed.

The model assumes trustworthy identity-bound receipts, stable terminal facts,
a single dispatch and isolation between native environments. It abstracts the
identity checks into receipt categories. It does not prove a running receiver
or that Anthropic will exhibit the delayed-request behaviour.

- [Formal tests](../../internal/temporalstate/queue_handoff_formal_test.go)
  compare seven evidence cases with today's Go recovery path. Only an
  original matching receipt permits release in that comparison. The proposed
  model additionally accepts the independent journal. The tests also check
  eight broken rules, two successful paths and the limit on eventual reuse.
- [HTTP simulator test](../../internal/anthropic/queue_handoff_test.go)
  deliberately delays one poll before selection. The Go adapter verifies
  stopped work and an absent session before the simulator makes B available
  to that old request. No second poll, acknowledgement or launch is needed.
- [Temporal test](../../internal/temporalstate/queue_integration_test.go)
  checks independent ownership across rollover, restart and standby cleanup.
  It uses synthetic environment IDs and no live provider.

Run `make test-formal`, `make test` and `make test-integration` from the
repository root. The [combined crash test](../durablejourney/recovery_test.go)
kills a real worker after the simulated poll is accepted. The controller
cannot see the test harness's knowledge that the request already finished.
