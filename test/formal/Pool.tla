------------------------------ MODULE Pool ------------------------------
EXTENDS Naturals, TLC, Json
CONSTANT Fault
Tasks == {"a","b"}
Queues == {1,2}
Slot(n) == 1 + ((n-1) % 2)
VARIABLES owner, rejected, retired, probe, reply, phase, blocked
vars == <<owner,rejected,retired,probe,reply,phase,blocked>>

\* Two overlapping executions. Queue 1 may already have an unrelated
\* reservation, including one permanently quarantined after a lost poll.
Init ==
  /\ blocked \in BOOLEAN
  /\ owner \in [Queues -> {"","other"}]
  /\ (blocked => owner[1] = "other")
  /\ rejected = [t \in Tasks |-> [q \in Queues |-> 0]]
  /\ retired = [t \in Tasks |-> 0]
  /\ probe = [t \in Tasks |-> 1]
  /\ reply = [t \in Tasks |-> "none"]
  /\ phase = [t \in Tasks |-> "select"]

Grant(t,n) ==
  LET q == Slot(n) IN
    /\ (retired[t] # q \/ Fault = "resurrect")
    /\ (rejected[t][q] < n \/ Fault = "forget")
    /\ (owner[q] \in {"",t} \/ Fault = "steal")

\* Simulate a delayed duplicate of any previously issued request. The
\* reservation and the delivery of its reply are separate durable steps.
Ask(t,n) ==
  LET q == Slot(n)
      ok == Grant(t,n)
      current == n = probe[t] /\ phase[t] = "select"
  IN
  /\ owner' = IF ok THEN [owner EXCEPT ![q] = t] ELSE owner
  /\ rejected' = IF ~ok /\ retired[t] # q /\ rejected[t][q] < n
                  THEN [rejected EXCEPT ![t][q] = n] ELSE rejected
  /\ reply' = IF current THEN [reply EXCEPT ![t] = IF ok THEN "yes" ELSE "busy"]
              ELSE reply
  /\ UNCHANGED <<retired, probe, phase, blocked>>

\* The saved sequence and queue decisions survive restart. A lost answer
\* only permits asking the same reservation question again.
Lose(t) ==
  /\ reply[t] # "none"
  /\ reply' = [reply EXCEPT ![t] = IF Fault = "skip" THEN "busy" ELSE "none"]
  /\ UNCHANGED <<owner, rejected, retired, probe, phase, blocked>>
Commit(t) ==
  /\ phase[t] = "select" /\ reply[t] # "none"
  /\ reply' = [reply EXCEPT ![t] = "none"]
  /\ IF reply[t] = "yes" THEN
       /\ phase' = [phase EXCEPT ![t] = "bound"] /\ UNCHANGED probe
     ELSE
       /\ probe[t] < 4 /\ probe' = [probe EXCEPT ![t] = @ + 1]
       /\ UNCHANGED phase
  /\ UNCHANGED <<owner, rejected, retired, blocked>>

\* No new probe after binding, even on a lost provider response.
Ambiguous(t) ==
  /\ phase[t] = "bound"
  /\ phase' = [phase EXCEPT ![t] = "held"]
  /\ UNCHANGED <<owner, rejected, retired, probe, reply, blocked>>
Close(t) ==
  LET q == Slot(probe[t]) IN
  /\ (phase[t] # "held" \/ Fault = "releaseHeld")
  /\ retired' = [retired EXCEPT ![t] = q]
  /\ owner' = IF owner[q] = t THEN [owner EXCEPT ![q] = ""] ELSE owner
  /\ phase' = IF phase[t]="held" THEN phase ELSE [phase EXCEPT ![t] = "closed"]
  /\ reply' = [reply EXCEPT ![t] = "none"]
  /\ UNCHANGED <<rejected, probe, blocked>>
Available(q) ==
  /\ owner[q] = "other" /\ ~(q=1 /\ blocked)
  /\ owner' = [owner EXCEPT ![q] = ""]
  /\ UNCHANGED <<rejected, retired, probe, phase, reply, blocked>>
Next ==
  \/ \E q \in Queues : Available(q)
  \/ \E t \in Tasks :
      \/ \E n \in 1..probe[t] : Ask(t,n)
      \/ Lose(t) \/ Commit(t) \/ Ambiguous(t) \/ Close(t)
Spec == Init /\ [][Next]_vars
Pinned == \A t \in Tasks : phase[t] \in {"bound","held"} => owner[Slot(probe[t])] = t
NoGhost == \A q \in Queues : \A t \in Tasks :
              owner[q] = t => (phase[t] # "closed" /\ Slot(probe[t]) = q)
Quarantine == blocked => owner[1] = "other"
NoFallback == ~(blocked /\ phase["a"] = "bound" /\ owner[2] = "a")
NoSecondPass == ~(probe["a"] > 2 /\ phase["a"] = "bound")
NoConcurrent == ~(owner[1] = "a" /\ owner[2] = "b" /\ phase["a"]="bound" /\ phase["b"]="bound")

\* Compare the real queue handler with reachable decisions for the first
\* execution, including a delayed first request after handoff.
Export ==
  LET n == probe["a"]
      q == Slot(n)
  IN PrintT(ToJson([owner |-> owner[q], retired |-> retired["a"]=q,
     rejected |-> rejected["a"][q], sequence |-> n, grant |-> Grant("a",n),
     replay |-> Grant("a",IF n>2 THEN n-2 ELSE n)]))
========================================================================
