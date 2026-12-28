-------------------------- MODULE WorkerReceipt --------------------------
EXTENDS Naturals, TLC, Json
CONSTANT Fault
VARIABLE receipt

Empty == [worker |-> "", sequence |-> 0, state |-> ""]
Receipts == [worker : {"alice", "bob"}, sequence : 1..3, state : {"running", "stopped"}] \cup {Empty}
Init == receipt = Empty

\* Identity is fixed after the first receipt, including a stop reported
\* before a running acknowledgement. An exact replay is harmless.
Accept(previous, next) ==
  \/ next = previous
  \/ /\ next.worker # ""
     /\ (previous.worker \in {"", next.worker} \/ Fault = "move")
     /\ (next.sequence > previous.sequence \/ Fault = "stale")
     /\ (previous.state # "stopped" \/ Fault = "reopen")

Next == \E next \in Receipts : Accept(receipt, next) /\ receipt' = next
Spec == Init /\ [][Next]_receipt
PermanentStop == receipt.state = "stopped" =>
  \A next \in Receipts : Accept(receipt, next) => next = receipt
FixedOwner == receipt.worker # "" =>
  \A next \in Receipts : Accept(receipt, next) => next.worker = receipt.worker
FreshSequence ==
  \A next \in Receipts : Accept(receipt, next) /\ next # receipt => next.sequence > receipt.sequence
StopBeforeRunningReachable == receipt # [worker |-> "alice", sequence |-> 1, state |-> "stopped"]

Export == \A next \in Receipts :
  PrintT(ToJson([previous |-> receipt, next |-> next, accepted |-> Accept(receipt, next)]))
=========================================================================
