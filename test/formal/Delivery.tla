------------------------------ MODULE Delivery ------------------------------
EXTENDS Naturals, FiniteSets, TLC, Json
CONSTANT Fault
Workers == {"a", "b"}
Limit == 3
BlindRetry == Fault = "blind"
FalseProof == Fault = "falseProof"
VARIABLES phase, intents, proofs, posts, accepted, visible, confirmed, lost
vars == <<phase, intents, proofs, posts, accepted, visible, confirmed, lost>>
Init ==
  /\ phase = [w \in Workers |-> "idle"]
  /\ intents = 0 /\ proofs = 0 /\ posts = 0 /\ accepted = 0
  /\ visible = FALSE /\ confirmed = FALSE /\ lost = FALSE

\* One delivery, one recipient execution. Competing workers serialize only
\* the successful intent write. This abstracts the revision and owner checks.
SaveIntent(w) ==
  /\ phase[w] = "idle" /\ ~confirmed /\ ~visible /\ intents < Limit
  /\ (intents = proofs \/ (BlindRetry /\ lost))
  /\ phase' = [phase EXCEPT ![w] = "ready"]
  /\ intents' = intents + 1 /\ lost' = FALSE
  /\ UNCHANGED <<proofs, posts, accepted, visible, confirmed>>

PreflightFails(w) ==
  /\ phase[w] = "ready"
  /\ phase' = [phase EXCEPT ![w] = "proofInMemory"]
  /\ UNCHANGED <<intents, proofs, posts, accepted, visible, confirmed, lost>>

SaveProof(w) ==
  /\ phase[w] = "proofInMemory"
  /\ phase' = [phase EXCEPT ![w] = "idle"]
  /\ proofs' = proofs + 1
  /\ UNCHANGED <<intents, posts, accepted, visible, confirmed, lost>>

\* Dropping a worker also represents losing a proof before its save.
Crash(w) ==
  /\ phase[w] # "idle"
  /\ phase' = [phase EXCEPT ![w] = "idle"]
  /\ UNCHANGED <<intents, proofs, posts, accepted, visible, confirmed, lost>>

\* The provider can accept a request without the sender learning that fact.
\* No deduplication assumed. posts and accepted are observer-only counts.
Post(w, succeeds) ==
  /\ phase[w] = "ready"
  /\ phase' = [phase EXCEPT ![w] = IF succeeds THEN "ackPending" ELSE "idle"]
  /\ posts' = posts + 1
  /\ accepted' = IF succeeds THEN accepted + 1 ELSE accepted
  /\ lost' = ~succeeds
  /\ UNCHANGED <<intents, proofs, visible, confirmed>>

LoseResponse(w) ==
  /\ phase[w] = "ackPending"
  /\ phase' = [phase EXCEPT ![w] = "idle"]
  /\ lost' = TRUE
  /\ UNCHANGED <<intents, proofs, posts, accepted, visible, confirmed>>

\* Negative control. A faulty adapter reports "never sent" after acceptance.
Misclassify(w) ==
  /\ FalseProof /\ phase[w] = "ackPending"
  /\ phase' = [phase EXCEPT ![w] = "proofInMemory"]
  /\ UNCHANGED <<intents, proofs, posts, accepted, visible, confirmed, lost>>

SaveAck(w) ==
  /\ phase[w] = "ackPending"
  /\ phase' = [phase EXCEPT ![w] = "idle"]
  /\ confirmed' = TRUE
  /\ UNCHANGED <<intents, proofs, posts, accepted, visible, lost>>

PublishReceipt ==
  /\ accepted > 0 /\ ~visible
  /\ visible' = TRUE
  /\ UNCHANGED <<phase, intents, proofs, posts, accepted, confirmed, lost>>

Reconcile ==
  /\ visible /\ ~confirmed
  /\ confirmed' = TRUE
  /\ UNCHANGED <<phase, intents, proofs, posts, accepted, visible, lost>>

Step ==
  \/ \E w \in Workers :
       \/ SaveIntent(w) \/ PreflightFails(w) \/ SaveProof(w) \/ Crash(w)
       \/ Post(w, TRUE) \/ Post(w, FALSE) \/ LoseResponse(w) \/ SaveAck(w) \/ Misclassify(w)
  \/ PublishReceipt \/ Reconcile

Ledger == [intents |-> intents, proofs |-> proofs, confirmed |-> confirmed]
Next == Step /\ PrintT(ToJson([before |-> Ledger, after |-> Ledger']))
Spec == Init /\ [][Next]_vars /\ WF_vars(Reconcile)
        /\ (Fault = "silent" \/ WF_vars(PublishReceipt))
TypeOK ==
  /\ phase \in [Workers -> {"idle", "ready", "proofInMemory", "ackPending"}]
  /\ intents \in 0..Limit /\ proofs \in 0..intents
  /\ posts \in 0..intents /\ accepted \in 0..posts
  /\ visible \in BOOLEAN /\ confirmed \in BOOLEAN /\ lost \in BOOLEAN
NoDuplicatePost == posts <= 1
NoDuplicateAcceptance == accepted <= 1
Evidence == confirmed => accepted > 0
Pending == {w \in Workers : phase[w] \in {"ready", "proofInMemory"}}
Balance == proofs + posts + Cardinality(Pending) <= intents /\ intents <= proofs + 1
EventuallyConfirmed == (accepted > 0) ~> confirmed
\* Negated reachability check. Failure demonstrates a real successful retry.
NeverRecovered == ~(proofs > 0 /\ confirmed)
=============================================================================
