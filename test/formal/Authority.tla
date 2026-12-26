--------------------------- MODULE Authority ---------------------------
EXTENDS Naturals, TLC, Json
CONSTANT Fault
VARIABLES active, revoked, desired, expired, cleanup, terminal
vars == <<active, revoked, desired, expired, cleanup, terminal>>

\* Changes are serialized at the durable task. A saved pause can be resumed.
\* Cancellation, expiry, terminal state and cleanup cannot be undone here.
Init ==
  /\ active = 1 /\ revoked = FALSE /\ desired = "running"
  /\ expired = FALSE /\ cleanup = FALSE /\ terminal = FALSE
Next ==
  \/ /\ desired # "cancelled" /\ desired' \in {"running", "paused", "cancelled"}
     /\ UNCHANGED <<active, revoked, expired, cleanup, terminal>>
  \/ /\ active = 1 /\ active' = 2 /\ revoked' = FALSE
     /\ UNCHANGED <<desired, expired, cleanup, terminal>>
  \/ /\ revoked' = TRUE /\ UNCHANGED <<active, desired, expired, cleanup, terminal>>
  \/ /\ expired' = TRUE /\ UNCHANGED <<active, revoked, desired, cleanup, terminal>>
  \/ /\ cleanup' = TRUE /\ UNCHANGED <<active, revoked, desired, expired, terminal>>
  \/ /\ terminal' = TRUE /\ UNCHANGED <<active, revoked, desired, expired, cleanup>>

\* Check authority at the grant point. A previously authorized request may
\* still finish after a cancellation. A grant cannot retract external effects.
Grant(g) == /\ desired = "running" /\ ~cleanup /\ ~terminal /\ ~revoked
            /\ (~expired \/ Fault = "late")
            /\ (active = g \/ (Fault = "stale" /\ g < active))
Spec == Init /\ [][Next]_vars
OneAttempt == ~(Grant(1) /\ Grant(2))
Fenced == (expired \/ cleanup \/ terminal \/ revoked \/ desired # "running")
          => ~(Grant(1) \/ Grant(2))
Export == PrintT(ToJson([active |-> active, revoked |-> revoked, desired |-> desired,
   expired |-> expired, cleanup |-> cleanup, terminal |-> terminal,
   first |-> Grant(1), second |-> Grant(2)]))
========================================================================
