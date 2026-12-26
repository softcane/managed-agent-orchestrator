-------------------------- MODULE QueueHandoff --------------------------
EXTENDS Naturals, TLC, Json
CONSTANT Fault
\* A saved intent, one possibly delayed request, a waiting task B. A's
\* queued work can exist before a poll is delivered. "wire" is hidden from
\* the release decision. A separate receiver may survive the worker crash.
VARIABLES crashed, wire, receipt, fenced, workStopped, sessionGone, workerGone,
          verified, owner, route, pendingRelease
vars == <<crashed, wire, receipt, fenced, workStopped, sessionGone, workerGone,
          verified, owner, route, pendingRelease>>

Init ==
  /\ crashed = FALSE
  /\ wire = "pending" /\ receipt = "none" /\ fenced = FALSE
  /\ workStopped = FALSE /\ sessionGone = FALSE /\ workerGone = FALSE
  /\ verified = FALSE /\ pendingRelease = FALSE
  /\ owner = "a" /\ route = "waiting"

\* Losing the process does not remove a request already in the network.
Crash ==
  /\ ~crashed /\ crashed' = TRUE
  /\ UNCHANGED <<wire, receipt, fenced, workStopped, sessionGone, workerGone,
                 verified, owner, route, pendingRelease>>

\* A single request cannot both finish on A and later take B's work.
\* A lost reply, a receipt for another intent and an unrelated item are
\* deliberately different from a durable match for THIS request and A.
Reply ==
  /\ wire = "pending"
  /\ \/ /\ ~workStopped /\ ~sessionGone
        /\ wire' = "a"
        /\ receipt' \in (IF crashed THEN {"buffered", "none"}
                                    ELSE {"original", "buffered", "none"})
     \/ /\ wire' = "foreign" /\ receipt' = "foreign"
     \/ /\ route = "same" /\ wire' = "tookB" /\ receipt' = "none"
  /\ UNCHANGED <<crashed, fenced, workStopped, sessionGone, workerGone, verified,
                 owner, route, pendingRelease>>

\* Durable receiver is a proposal. It can write an exact result only if
\* it actually received one. It can itself crash before that write.
Journal ==
  /\ crashed /\ receipt = "buffered" /\ receipt' \in {"journal", "none"}
  /\ UNCHANGED <<crashed, wire, fenced, workStopped, sessionGone, workerGone,
                 verified, owner, route, pendingRelease>>
Stale ==
  /\ wire = "pending" /\ receipt = "none" /\ receipt' = "earlier"
  /\ UNCHANGED <<crashed, wire, fenced, workStopped, sessionGone, workerGone,
                 verified, owner, route, pendingRelease>>

\* No new sends by A after fencing. It cannot retract a request in flight.
Fence ==
  /\ crashed /\ fenced' = TRUE
  /\ UNCHANGED <<crashed, wire, receipt, workStopped, sessionGone, workerGone,
                 verified, owner, route, pendingRelease>>
Cleanup ==
  /\ fenced
  /\ \/ /\ workStopped' = TRUE /\ UNCHANGED <<crashed, sessionGone, workerGone>>
     \/ /\ sessionGone' = TRUE /\ UNCHANGED <<crashed, workStopped, workerGone>>
     \/ /\ workerGone' = TRUE /\ UNCHANGED <<crashed, workStopped, sessionGone>>
  /\ UNCHANGED <<crashed, wire, receipt, fenced, verified, owner, route, pendingRelease>>

\* Terminal facts are assumed stable for immutable IDs. Record the evidence
\* before a separate queue Update. Missing or inconclusive reads may wait.
Settled == fenced /\ workStopped /\ sessionGone /\ workerGone
Verify ==
  /\ fenced /\ workStopped /\ sessionGone /\ (workerGone \/ Fault = "forceOnly")
  /\ verified' = TRUE
  /\ UNCHANGED <<crashed, wire, receipt, fenced, workStopped, sessionGone, workerGone,
                 owner, route, pendingRelease>>
Exact == receipt \in {"original", "journal"}
MayRelease ==
  \/ verified /\ (Exact \/ Fault = "cleanupOnly"
                    \/ (Fault = "oldReceipt" /\ receipt = "earlier")
                    \/ (Fault = "wrongItem" /\ receipt = "foreign"))
  \/ (Fault = "timeout" /\ fenced)
Prepare ==
  /\ owner = "a" /\ MayRelease /\ pendingRelease' = TRUE
  /\ UNCHANGED <<crashed, wire, receipt, fenced, workStopped, sessionGone, workerGone,
                 verified, owner, route>>
\* pendingRelease may be redelivered after rollover or a lost Update reply.
Release ==
  /\ pendingRelease /\ (owner = "a" \/ Fault = "lateRelease")
  /\ owner' = "free"
  /\ UNCHANGED <<crashed, wire, receipt, fenced, workStopped, sessionGone, workerGone,
                 verified, route, pendingRelease>>
Grant ==
  /\ owner = "free" /\ route = "waiting"
  /\ owner' = "b" /\ route' = "same"
  /\ UNCHANGED <<crashed, wire, receipt, fenced, workStopped, sessionGone, workerGone,
                 verified, pendingRelease>>
\* New admission on an independently provisioned queue. A profile alias
\* resolving to the old environment would instead expose B to A's request.
Spare ==
  /\ verified /\ ~Exact /\ route = "waiting"
  /\ route' = IF Fault = "alias" THEN "same" ELSE "spare"
  /\ UNCHANGED <<crashed, wire, receipt, fenced, workStopped, sessionGone, workerGone,
                 verified, owner, pendingRelease>>

\* Even an exact receipt is insufficient if the transport can duplicate
\* a poll outside the single-dispatch contract.
Duplicate ==
  /\ Fault = "duplicateRequest" /\ route = "same" /\ wire = "a"
  /\ wire' = "tookB"
  /\ UNCHANGED <<crashed, receipt, fenced, workStopped, sessionGone, workerGone,
                 verified, owner, route, pendingRelease>>

Next == Crash \/ Duplicate \/ Reply \/ Journal \/ Stale \/ Fence \/ Cleanup \/ Verify
        \/ Prepare \/ Release \/ Grant \/ Spare
Spec == Init /\ [][Next]_vars /\ WF_vars(Prepare) /\ WF_vars(Release)
        /\ WF_vars(Grant) /\ WF_vars(Spare)

NoTheft == wire # "tookB"
RetiredSafely == owner # "a" => (Settled /\ wire = "a")
SuccessorOwns == route = "same" => owner = "b"
NoGuess == owner # "a" => (verified /\ Exact)
ReleaseProgress == (verified /\ Exact) ~> (owner # "a")
AdmissionProgress == verified ~> (route # "waiting")
AlwaysReuse == verified ~> (owner # "a")
NoRecoveredHandoff == ~(receipt = "journal" /\ route = "same")
NoIsolatedAdmission == ~(wire = "pending" /\ route = "spare" /\ owner = "a")
Export == IF verified /\ owner = "a"
          THEN PrintT(ToJson([wire |-> wire, receipt |-> receipt, release |-> MayRelease]))
          ELSE TRUE
=========================================================================
