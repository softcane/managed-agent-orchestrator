# Repository tasks and recovery

Declare Git repositories in the task request. Each entry has a DNS label alias,
a URL, a ref and an explicit `access` value of `read` or `write`. Admission
records the exact starting commit for each alias. Set `checkout` to the aliases
the coordinator needs. Select the worker's aliases with `repositories` on
`workflow_delegate`. Use an empty list for an assignment without a checkout.
Only assignments with selected checkouts need self-hosted Agent Sandbox compute.

## Configure Git access

Use `https://github.com/OWNER/REPOSITORY.git`. A public read-only repository
can omit `credential_ref`. Supply a same-namespace Kubernetes Secret name and
key for a private repository or for HTTPS write access. Give each token access
to its repository and only the permissions the assigned agents need. The same
alias uses the same credential wherever it is selected. GitHub enforces the
token's actual permissions. A task's `read` declaration does not downscope a
write-capable token.

The service uses the credential to resolve and verify Git refs. The selected
Sandbox receives the token in a read-only Secret mount accessible to its agent.
The Git credential helper supplies it for the matching repository URL. Keep
tokens out of prompts and command output. Configure the orchestrator and each
selected SandboxTemplate's network policy to allow HTTPS to the Git remote.
For writable repositories, allow agents to push task branches under
`refs/heads/tasks/`.

The service allowlist defaults to `github.com`. Set `--git-allowed-host` for
each additional deployment-approved destination you want to configure, including
`github.com` explicitly if you still need it. An entry can include a port.
For a local HTTPS fixture with a private CA, set `--git-ca-file` to an absolute
path to a trusted PEM certificate in the service. In the SandboxTemplate, mount
that CA and point the connector's `GIT_SSL_CAINFO` at its path. The init container
shares the mount and copies that environment setting. Use
`--local-repository-root` for isolated filesystem fixtures only.

## Work in a checkout

An init container prepares each selected alias under
`<working_dir>/repos/<alias>` before the provider connector starts. The
SandboxTemplate must supply a writable workspace volume shared by the init
container and connector. It may be ephemeral or a dedicated PVC.
The checkout has a normal Git `origin`.

For repository checkouts, omit `subPathExpr` on all connector mounts. The init
container shares those mounts and has a separate environment, so it cannot
reliably expand the same variables.

A writable checkout uses the branch `tasks/<task-id>/<member-id>`. Run regular
shell commands to edit and test code. Configure Git identity if needed, commit
your changes and push the branch:

```sh
cd /workspace/repos/orders
git status
python3 -B -m unittest -v test_service
git add service.py test_service.py README.md
git commit -m 'Handle duplicate webhook deliveries'
git push -u origin HEAD
git symbolic-ref HEAD
git rev-parse HEAD
```

Record the full ref and SHA in `workflow_result` with the role's outputs.
For example, a developer saves a candidate for review:

```json
{
  "complete_task": false,
  "outcome": "success",
  "repositories": {
    "orders": {
      "ref": "refs/heads/tasks/<task-id>/<member-id>",
      "commit": "0123456789abcdef0123456789abcdef01234567"
    }
  },
  "outputs": [
    {"name": "implementation", "kind": "text", "content": "Identical retries reuse the original order."}
  ],
  "test_report": "python3 -B -m unittest -v test_service exited 0."
}
```

Replace the example ref and SHA with those from Git. The service checks that
the reported commit is reachable from the remote ref at acceptance. A saved result
retains that exact SHA even if someone moves the ref later. Keep the Git refs
available for reviewers and callers. Open and merge pull requests through your
normal Git hosting workflow. The orchestrator leaves remote task branches in
place at cleanup.

## Review and deliver a result

Set `spec.reviewRequired` explicitly on every WorkflowTemplate. Use `true`
to require independent approval of a candidate covering the full set of
delivered aliases and commits. Use `false` when the workflow can deliver
without approval. A different member can review a coordinator-authored draft
or a worker's saved result. Send the reviewer the
candidate result ID, refs and exact SHAs. The reviewer fetches the candidate
using ordinary Git from its own checkout:

```sh
cd /workspace/repos/orders
git fetch origin "$CANDIDATE_REF"
git merge-base --is-ancestor "$CANDIDATE_COMMIT" FETCH_HEAD
git checkout --detach "$CANDIDATE_COMMIT"
# Run the repository’s own checks here, for example:
python3 -B -m unittest discover
```

After inspecting the code and running the checks, the reviewer calls
`workflow_review`:

```json
{
  "result_id": "<candidate result ID>",
  "approved": true,
  "findings": "Identical retries reuse the original order ID after a restart.",
  "test_report": "The webhook regression tests passed."
}
```

The service checks the reviewer's worktrees for clean Git status and exact
candidate commits. Reports on `workflow_result` and `workflow_review` are
optional, limited to 8,192 bytes each and marked as `agent_reported` when supplied.
Use `workflow_evidence` with `kind: "reviews"` to read saved decisions. The tool
limits each JSON page to 256 KiB for plans, questions, reviews and result
summaries. A larger saved item appears alone. Continue with `next_offset`
until it returns `-1`.

Agents run their own tests in the terminal and report the commands and
outcomes. Run tests against a fresh checkout when local ignored files or
installed dependencies might affect the outcome. The task deadline still applies.

For a correction, save a new result and ask for review of that result. The
coordinator finishes with `workflow_result`, setting `complete_task: true` and
including the approved `repositories` and the required result IDs in
`references`. Fetch each delivered ref and verify the exact commit before
using its contents.

### Use a coordinator and one reviewer

1. Give the coordinator the writable alias in the task's `checkout` list.
2. Have the coordinator implement and push the change and save a candidate with
   `workflow_result` and `complete_task: false`.
3. Delegate review to a different member with the same repository alias. Send
   the saved candidate result ID and revisions.
4. After the other member approves, have the coordinator submit the final
   result with `complete_task: true`, the approved revisions and any required
   result references.

## Pause and resume repository work

Commit and push work you need to keep before pausing. The orchestrator first
checks that each live checkout matches its recoverable commit and has clean
Git status. Local changes hold the pause while the original worker remains
available. Send `resume` to supersede the pending pause, then push the changes.
Send `cancel` to end the task.

For a workspace that passes preflight, the orchestrator confirms the native
session or claim has stopped through the provider API, then checks Git again
before deleting compute. That provider acknowledgement gives no guarantee that
detached background processes have exited. If the second Git check finds local
changes, the service preserves the old Sandbox and its workspace PVC when
configured. The member reports `resources_retained` and task status shows
`workspace_retention: true`.

A fresh attempt starts from the remote assignment branch if it exists, or uses
the admission baseline. The branch name stays the same across attempts. Its
continuation warns when the predecessor holds local changes. Inspect that
workspace before cleanup if you need those changes. After successful
completion, send `cleanup` to release retained resources. Cancellation or
deadline expiry removes these workspaces unless the task originally requested
inspection retention.

## Dedicated workspace storage

To retain unsaved files across Pod replacement, add one `workspace` claim to
the role's SandboxTemplate. Remove the `workspace` entry from
`spec.podTemplate.spec.volumes`, and keep the worker's writable mount at
`/workspace`:

```yaml
spec:
  volumeClaimTemplates:
    - metadata:
        name: workspace
      spec:
        storageClassName: your-qualified-storage-class
        volumeMode: Filesystem
        accessModes: [ReadWriteOnce]
        resources:
          requests:
            storage: 8Gi
```

When adding this storage to a SandboxTemplate, preserve its managed network
policy, non-root security context, Pod identity environment
variable and startup gate. Set the Profile's working directory to `/workspace`.
Choose a StorageClass that provisions fresh storage and supports the worker's
UID and `fsGroup`. Admission requires an explicit class and a positive storage
request. `ReadWriteOncePod` is also accepted when supported by the CSI driver;
`volumeMode` may be omitted and means `Filesystem`.

Only one claim named `workspace` is supported. Existing claim mounts, prebound
PVs, selectors, clones, snapshot sources, claim labels/annotations, volume
attributes, block devices, shared access modes and subpath mounts are rejected.
Other Pod volumes may still use `emptyDir`, but cannot override the workspace.
Templates without claim templates retain the existing ephemeral behavior.
Set workspace capacity through the SandboxTemplate, StorageClass and deployment
quota. The task keeps its accepted template. Template edits affect future tasks.

Agent Sandbox creates `workspace-<sandbox-name>` and owns that PVC, following its
[claim lifecycle contract](https://github.com/kubernetes-sigs/agent-sandbox/blob/v1.0.11/api/v1beta1/sandbox_types.go#L274-L289). The
orchestrator checks its ownership and bound state before connector release. A replacement Pod of the same Sandbox reuses its claim and
requires a new Pod UID startup gate release. The preparation receipt records
the PVC UID. Within the same execution, preparation preserves files on that
verified volume, including local edits.

When a Pod reaches `Failed`, the orchestrator can delete that exact Pod and let
Agent Sandbox replace it on the same verified PVC. It saves the failed Pod UID
before deletion and checks ownership, PVC identity and deletion preconditions.
The provider session, Anthropic claim, Sandbox and workspace remain unchanged.
Each execution permits three Pod recoveries, including direct Pod deletions; a fourth failure holds
the execution with `sandbox_restart_limit_reached`, preserving its workspace for
inspection or an explicit lifecycle command. Service restarts do not reset this
budget. The original task deadline still applies. Deploy the updated namespace Role, which adds Pod deletion permission.

If a Pod loses its workspace, a fresh attempt uses the latest remote assignment
branch or the admission baseline. Uncommitted edits and commits that exist only in the
lost checkout are gone. Unresolved provider operations may require inspection
before a fresh attempt can start.

The service also pins the running Pod UID and workspace claim. If a Pod disappears
and Agent Sandbox creates its successor before the service observes a `Failed`
phase, the successor remains gated until the previous worker's recovery records
are saved. A changed or unverified claim does not authorize connector startup.
A PVC that is still provisioning remains pending.

For Anthropic, recovery saves unresolved built-in calls and the verified old
worker heartbeat before replacement. It reports an interrupted call's outcome as
unknown, confirms the native result, and gives the replacement the saved lease
heartbeat through its Pod-specific startup gate. It does not blindly rerun the
command or repost a result with uncertain acceptance. External side effects
still require verification before any retry.

The Anthropic worker image uses `STOPSIGNAL SIGKILL`: infrastructure Pod deletion
interrupts the worker instead of allowing the native CLI's SIGTERM handler to
stop its work claim. Task cancellation and cleanup remain explicit provider API
operations owned by the orchestrator. A stopped claim cannot resume.
Native shutdown-time memory synchronization falls outside this recovery guarantee.

Persistent workspace recovery requires a matching PVC UID. If the receipt lacks
that identity, the task stays held after Pod replacement.

Deleting the Sandbox retires its claim. A new task attempt receives a fresh
Sandbox and claim, and restores the remote assignment branch or admission baseline for repository tasks. Completion
and cancellation wait for the dedicated claim to disappear. The StorageClass's
PV reclaim policy determines whether underlying storage is deleted or retained;
the orchestrator does not delete PVs or bypass PVC finalizers. This workspace
claim is separate from the service's shared `mao-data` storage and Temporal's
history storage. Node or volume loss depends on the selected storage system.

`make test-operational` exercises the normal project image with simulated
providers: unsaved file survival before any push and before replacement
connector startup, three actual connector crashes with service restarts and
unchanged provider identities, concurrent claim isolation, full Sandbox loss followed by
Git recovery on a fresh claim, missing-StorageClass cancellation, and
cleanup held by a PVC finalizer. It records file hashes and Pod/Sandbox/PVC/PV
UIDs and verifies claim/PV deletion using Kind's `standard` Delete-policy class.
This single-node test does not qualify a production CSI driver or node-loss
recovery.

The container-image workflow runs this journey on pull requests and retains its
simulated operational evidence for seven days.

## Preserve the state needed to resume

- Back up Temporal data, the artifact root and the
  encryption key. Keep the key in deployment secret storage. Replicas need
  access to the same durable root and the key that encrypted their histories.
- If an encrypted payload is missing or damaged, restore the referenced artifact
  from backup. Temporal needs the original bytes to replay its history.
- If work is paused, inspect the task's suspension or restoration state before
  issuing a resume. The original deadline remains in force.
- Restart workers with the same build. Use a task command to drive cleanup
  and verify closure in the API. [Reinstall](deployment.md#reinstall-for-a-new-release)
  when changing releases.

See [Temporal execution](../internal/temporalexec/README.md) for durable
ownership, retention and restart behavior.

## Message and cross-task claim recovery

Messages have durable send intent. A retry is permitted only when the adapter
records that no mutation request was dispatched. Before sending, the adapters
check the current attempt's authority again; Claude also waits for pending
synchronous root tools to settle. A timeout or rejected response after POST is
not a non-dispatch proof. Such uncertainty still needs an exact native receipt
or the recipient's acknowledged read from the durable inbox. Required answers
and independent review remain required.

### Reuse an Anthropic environment after cancellation

Anthropic can [enqueue work when it creates a self-hosted session](https://platform.claude.com/docs/en/api/http/beta/environments/work/poll).
Session deletion, work shutdown and queue delivery are separate operations.
A stopped item can still have an undelivered or unacknowledged queue entry.

If cancellation arrives before polling, the service looks up work for
the owned session and environment. It saves the exact identity before
shutdown, without a secret. Before releasing the reservation, it verifies
the work is stopped, the session is absent and owned compute is gone.
Missing or conflicting evidence keeps the reservation. A lost poll reply
[still quarantines the queue](../test/formal/queue-handoff.md), even after
the service finds and stops the execution's work.

Temporal saves a retirement receipt when a closed execution releases its
queue after a confirmed claim or verified cleanup without an outstanding
poll. File-only retention after ordinary worker shutdown can preserve a
receipt. Retaining native work for inspection cannot supply this proof.
Receipts contain identities and an authority digest, survive history
rollover and add one small record per settled execution. Protect queue
history along with task history.

If a later poll delivers that stopped item, the service checks the previous
owner and the current reservation. Cross-task checks require the same
namespace, account, environment and security scopes. The service reads
the exact stopped work again and checks the old session is absent. It
records the disposition before issuing a separate poll. A repeated delivery
of the same retired identity in one execution, an unknown owner or a
different scope stops progress. No stopped delivery authorizes a worker.

The [poll API](https://platform.claude.com/docs/en/api/http/beta/environments/work/poll)
supports a minimum age for reclaiming pending deliveries. The service uses
36,500 days because it never recovers an ambiguous claim by polling again.
This finite interval leaves fresh deliveries available. It cannot remove a
pending entry. Other pollers with a shorter interval may still receive it.
Keep one polling system per environment.

### Interpret queue statistics

[Queue statistics](https://platform.claude.com/docs/en/api/http/beta/environments/work/stats)
count waiting deliveries in `depth` and polled, unacknowledged deliveries
in `pending`. The oldest timestamp covers both. `workers_polling` covers
only workers that supplied an ID in the last 30 seconds.

- Check native work, session and worker identities before acting on a
  nonzero count. An expired heartbeat cannot establish shutdown.
- Never [acknowledge](https://platform.claude.com/docs/en/api/http/beta/environments/work/ack)
  stopped work to clear a metric. Acknowledgement starts the normal handoff.
- For an old delivery outside available history, an administrator can
  configure the exact `retiredWork` identity after independently proving
  ownership. The service still checks native shutdown. Routine cancellations
  require no configuration entry. Keep an unresolved claim on hold and use
  a separate standby environment if one is configured.

Anthropic Sandboxes use `--max-idle=0` with the pinned worker CLI. The task
deadline, release and cancellation control worker lifetime, so an idle developer
can remain available for a correction.
