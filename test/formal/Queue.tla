------------------------------ MODULE Queue ------------------------------
EXTENDS TLC, Json, FiniteSets, Naturals
CONSTANT Fault
Tasks == {"a", "b"}
VARIABLES owner, retired, phase, priorEmpty, cancelled, closed, native
vars == <<owner, retired, phase, priorEmpty, cancelled, closed, native>>

\* Two execution IDs share a native environment. Only the provider knows
\* native. A caller must decide whether to release from durable evidence.
Init ==
  /\ owner = "" /\ retired = {}
  /\ phase = [t \in Tasks |-> "idle"]
  /\ priorEmpty = {} /\ cancelled = {} /\ closed = {} /\ native = {}

CanAcquire(t) == t \notin retired /\ owner \in {"", t}
Held(t) == phase[t] \in {"intent", "reply", "unknown"}
CanRelease(t) == t \in closed /\ (~Held(t) \/ Fault = "releaseUnknown")

Acquire(t) ==
  /\ CanAcquire(t)
  /\ owner' = t
  /\ UNCHANGED <<retired, phase, priorEmpty, cancelled, closed, native>>

\* The task workflow and queue workflow are separate. A release may arrive
\* again after another execution has already reserved the same environment.
Release(t) ==
  /\ CanRelease(t)
  /\ retired' = retired \cup {t}
  /\ owner' = IF owner = t \/ (Fault = "lateRelease" /\ t \in retired) THEN "" ELSE owner
  /\ UNCHANGED <<phase, priorEmpty, cancelled, closed, native>>

Cancel(t) ==
  /\ cancelled' = cancelled \cup {t}
  /\ UNCHANGED <<owner, retired, phase, priorEmpty, closed, native>>

Intent(t) ==
  /\ owner = t /\ t \notin (cancelled \cup closed) /\ phase[t] = "idle"
  /\ phase' = [phase EXCEPT ![t] = "intent"]
  /\ UNCHANGED <<owner, retired, priorEmpty, cancelled, closed, native>>

\* Bound each task to one empty receipt followed by another poll. An empty
\* response and the reset are committed together. A lost response cannot reset.
Empty(t) ==
  /\ phase[t] = "intent" /\ t \notin priorEmpty
  /\ priorEmpty' = priorEmpty \cup {t}
  /\ phase' = [phase EXCEPT ![t] = "idle"]
  /\ UNCHANGED <<owner, retired, cancelled, closed, native>>

Accept(t) ==
  /\ phase[t] = "intent"
  /\ native' = native \cup {t}
  /\ phase' = [phase EXCEPT ![t] = "reply"]
  /\ UNCHANGED <<owner, retired, priorEmpty, cancelled, closed>>

Observe(t) ==
  /\ phase[t] = "reply"
  /\ phase' = [phase EXCEPT ![t] = "owned"]
  /\ UNCHANGED <<owner, retired, priorEmpty, cancelled, closed, native>>

\* A crash before dispatch and a lost successful reply leave indistinguishable
\* durable evidence. The checker still tracks the actual native work.
Lose(t) ==
  /\ phase[t] \in {"intent", "reply"}
  /\ phase' = [phase EXCEPT ![t] = "unknown"]
  /\ UNCHANGED <<owner, retired, priorEmpty, cancelled, closed, native>>

ReuseOldReceipt(t) ==
  /\ Fault = "reuseEmpty" /\ t \in priorEmpty /\ phase[t] = "unknown"
  /\ phase' = [phase EXCEPT ![t] = "idle"]
  /\ UNCHANGED <<owner, retired, priorEmpty, cancelled, closed, native>>

\* Closure of known work requires native shutdown. An unknown claim stays
\* quarantined even when its task closes. Inspection retention is excluded.
Close(t) ==
  /\ t \in cancelled /\ phase[t] \in {"idle", "owned", "unknown"}
  /\ closed' = closed \cup {t}
  /\ native' = IF phase[t] = "owned" THEN native \ {t} ELSE native
  /\ UNCHANGED <<owner, retired, phase, priorEmpty, cancelled>>

Rollover ==
  /\ owner' = IF Fault = "forgetOwner" THEN "" ELSE owner
  /\ UNCHANGED <<retired, phase, priorEmpty, cancelled, closed, native>>

Next ==
  \/ Rollover
  \/ \E t \in Tasks : Acquire(t) \/ Release(t) \/ Cancel(t) \/ Intent(t)
                     \/ Empty(t) \/ Accept(t) \/ Observe(t) \/ Lose(t)
                     \/ ReuseOldReceipt(t) \/ Close(t)
Spec == Init /\ [][Next]_vars /\ \A t \in Tasks : WF_vars(Release(t))
Exclusive == Cardinality(native) <= 1
Quarantine == \A t \in Tasks : (Held(t) \/ t \in native) => owner = t
NoRetiredOwner == owner \notin retired
SafeRetry == \A t \in native : phase[t] # "idle"
Progress == \A t \in Tasks : CanRelease(t) ~> (t \in retired)
NoHandoff == ~("a" \in retired /\ "a" \in priorEmpty /\ phase["a"] = "owned" /\ "b" \in native)
Export == PrintT(ToJson([owner |-> owner, retiredA |-> "a" \in retired,
  retiredB |-> "b" \in retired, grantA |-> CanAcquire("a"), grantB |-> CanAcquire("b"),
  phase |-> phase["a"], prior |-> "a" \in priorEmpty, held |-> Held("a"),
  closed |-> "a" \in closed, release |-> CanRelease("a")]))
=============================================================================
