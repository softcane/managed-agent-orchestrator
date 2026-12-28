--------------------------- MODULE Cancellation ---------------------------
EXTENDS TLC, Json
CONSTANT Fault
\* A cancels with a session and unpolled work. Prior completed polls are
\* independent of a possible final intent. Only the provider sees wire.
VARIABLES history, attempted, wire, identity, closed, verified, released, delivered
vars == <<history, attempted, wire, identity, closed, verified, released, delivered>>
Init ==
  /\ history \in {"none", "empty", "retired"}
  /\ attempted \in BOOLEAN
  /\ wire = IF attempted THEN "pending" ELSE "idle"
  /\ identity = "missing" /\ closed = FALSE /\ verified = FALSE /\ released = FALSE /\ delivered = FALSE

\* A request can already have finished without the reply being saved.
Lost ==
  /\ wire = "pending" /\ ~closed /\ wire' = "finished"
  /\ UNCHANGED <<history, attempted, identity, closed, verified, released, delivered>>

\* Cleanup saves the work identity before shutdown. A mismatched session
\* is a defensive input to the receipt check, never a valid binding.
Discover ==
  /\ ~closed /\ identity = "missing" /\ identity' \in {"exact", "foreign"}
  /\ UNCHANGED <<history, attempted, wire, closed, verified, released, delivered>>

\* Verified records confirmed shutdown and session absence. A missing
\* item or legacy closure can leave incomplete evidence at recovery.
Close ==
  /\ ~closed /\ closed' = TRUE /\ verified' \in BOOLEAN
  /\ UNCHANGED <<history, attempted, wire, identity, released, delivered>>

Eligible ==
  /\ closed /\ (verified \/ Fault = "early")
  /\ identity = "exact" \/ Fault = "wrongSession"
  /\ ~attempted \/ Fault = "ignoreIntent" \/ (Fault = "oldEmpty" /\ history = "empty")
MayRelease == Eligible \/ (Fault = "releaseOnClose" /\ closed /\ ~attempted)
Release ==
  /\ MayRelease /\ released' = TRUE
  /\ UNCHANGED <<history, attempted, wire, identity, closed, verified, delivered>>

\* B can receive stopped work after release. A delayed request can instead
\* take B's work, even if cleanup stopped the exact item for A.
Deliver ==
  /\ released /\ identity = "exact" /\ Eligible /\ delivered' = TRUE
  /\ UNCHANGED <<history, attempted, wire, identity, closed, verified, released>>
Delayed ==
  /\ released /\ wire = "pending" /\ wire' = "tookB"
  /\ UNCHANGED <<history, attempted, identity, closed, verified, released, delivered>>

Next == Lost \/ Discover \/ Close \/ Release \/ Deliver \/ Delayed
Spec == Init /\ [][Next]_vars /\ WF_vars(Release)
NoTheft == wire # "tookB"
Bound == Eligible => (closed /\ verified /\ identity = "exact" /\ wire = "idle")
SafeRelease == released => (closed /\ verified /\ identity = "exact" /\ wire = "idle")
Progress == Eligible ~> released
NoDelivery == ~delivered
Export == PrintT(ToJson([history |-> history, attempted |-> attempted,
  identity |-> identity, closed |-> closed, verified |-> verified, eligible |-> Eligible,
  release |-> MayRelease]))
==========================================================================
