----------------------------- MODULE Review -----------------------------
EXTENDS Naturals, Sequences, TLC, Json
CONSTANT Fault
VARIABLES history, approvals, delivery, self
vars == <<history, approvals, delivery, self>>

\* Each ID is one immutable set of (alias, commit) pairs. The fourth set
\* represents an unreviewed revision on the very same branch as candidate 1.
Commits == <<{"app-A"}, {"docs-B"}, {"app-A", "docs-B"}, {"app-C"}>>
Init ==
  /\ history = <<>> /\ approvals = {}
  /\ delivery \in 1..4 /\ self \in BOOLEAN

Review(i, approve) ==
  /\ Len(history) < 2
  /\ history' = Append(history, IF approve THEN i ELSE i+3)
  /\ approvals' = IF approve THEN approvals \cup {i}
                  ELSE IF Fault = "ignoreRejection" THEN approvals
                  ELSE approvals \ {i}
  /\ UNCHANGED <<delivery, self>>

Next == \E i \in 1..3, vote \in BOOLEAN : Review(i, vote)
Spec == Init /\ [][Next]_vars
Approved == /\ (~self \/ Fault = "self")
            /\ IF Fault = "combine"
                  THEN Commits[delivery] = UNION {Commits[i] : i \in approvals}
                  ELSE \E i \in approvals : Commits[i] = Commits[delivery]

\* Check the decision independently against the original chronological votes.
Exact == Approved =>
  /\ ~self
  /\ \E k \in 1..Len(history) :
       /\ history[k] = delivery /\ delivery <= 3
       /\ \A j \in (k+1)..Len(history) : history[j] # delivery+3
Vote(k) == IF k <= Len(history) THEN history[k] ELSE 0
Export == PrintT(ToJson([first |-> Vote(1), second |-> Vote(2), self |-> self,
                          delivery |-> delivery, approved |-> Approved]))
=========================================================================
