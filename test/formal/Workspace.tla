--------------------------- MODULE Workspace ---------------------------
EXTENDS Naturals, TLC, Json
CONSTANT Fault
VARIABLES restarts, storage, phase, preflight, authorized, lateEdit, absent
vars == <<restarts, storage, phase, preflight, authorized, lateEdit, absent>>
Init ==
  /\ restarts = 0 /\ storage = "same" /\ phase = "running"
  /\ preflight \in BOOLEAN /\ authorized \in BOOLEAN
  /\ lateEdit \in BOOLEAN /\ absent \in BOOLEAN

\* A replacement Pod must have the same proven workspace UID and budget.
\* Saving intent spends the budget once. Crashes stutter on that saved intent.
Observe ==
  /\ phase = "running" /\ phase' = "replacement"
  /\ storage' \in {"same", "other", "unknown"}
  /\ UNCHANGED <<restarts, preflight, authorized, lateEdit, absent>>
Recover == (storage = "same" \/ Fault = "foreign") /\
           (restarts < 3 \/ Fault = "resetBudget")
Decide ==
  /\ phase = "replacement"
  /\ phase' = IF Recover THEN "saved" ELSE "held"
  /\ restarts' = IF Recover THEN restarts + 1 ELSE restarts
  /\ UNCHANGED <<storage, preflight, authorized, lateEdit, absent>>
Resume ==
  /\ phase = "saved" /\ phase' = "running"
  /\ UNCHANGED <<restarts, storage, preflight, authorized, lateEdit, absent>>

\* Pause only. Terminal cancellation and explicit purge have other rules.
\* preflight means Git was clean. authorized is a second authority check.
MayStop == preflight /\ authorized
ShouldRetain == lateEdit /\ Fault # "skipGit"
Stop ==
  /\ phase = "running" /\ MayStop /\ phase' = "stopped"
  /\ UNCHANGED <<restarts, storage, preflight, authorized, lateEdit, absent>>
Verify ==
  /\ phase = "stopped"
  /\ phase' = IF ShouldRetain THEN "retained" ELSE "deleting"
  /\ UNCHANGED <<restarts, storage, preflight, authorized, lateEdit, absent>>
Delete ==
  /\ phase = "deleting" /\ (absent \/ Fault = "earlyClose") /\ phase' = "gone"
  /\ UNCHANGED <<restarts, storage, preflight, authorized, lateEdit, absent>>
Finalize ==
  /\ phase = "deleting" /\ absent' = TRUE
  /\ UNCHANGED <<restarts, storage, phase, preflight, authorized, lateEdit>>
Next == Observe \/ Decide \/ Resume \/ Stop \/ Verify \/ Delete \/ Finalize
Spec == Init /\ [][Next]_vars /\ WF_vars(Finalize) /\ WF_vars(Delete)
Pinned == phase = "saved" => storage = "same"
Bounded == restarts <= 3
Preserved == phase \in {"deleting", "gone"} => preflight /\ authorized /\ ~lateEdit
Confirmed == phase = "gone" => absent
Progress == (phase = "deleting") ~> (phase = "gone")

\* Export replacement decisions and the outcomes of a pause from clean state.
Export ==
  IF phase = "replacement" THEN
    PrintT(ToJson([storage |-> storage, restarts |-> restarts, recover |-> Recover]))
  ELSE IF phase = "running" /\ restarts = 0 THEN
    PrintT(ToJson([preflight |-> preflight, authorized |-> authorized,
      lateEdit |-> lateEdit, absent |-> absent, stop |-> MayStop,
      retain |-> MayStop /\ ShouldRetain,
      delete |-> MayStop /\ ~ShouldRetain]))
  ELSE TRUE
========================================================================
