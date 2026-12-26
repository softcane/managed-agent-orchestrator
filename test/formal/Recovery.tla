------------------------------ MODULE Recovery ------------------------------
EXTENDS Naturals, Sequences, TLC, Json
CONSTANT Fault
VARIABLES scenario, history, done, created, deleted, polls
vars == <<scenario, history, done, created, deleted, polls>>

\* Each lane starts from a fixture checkpoint. Counts are relative to that
\* checkpoint. Preserve history so TLC explores both orders even when the
\* resulting durable state is identical.
Lanes == {"create", "claim", "cancel", "review", "workspace"}
Init == /\ scenario \in Lanes /\ history = <<>> /\ done = {}
        /\ created = 0 /\ deleted = 0 /\ polls = 0

Step(action, result, new, gone, claims) ==
  /\ action \notin done
  /\ done' = done \cup {action}
  /\ created' = created + new /\ deleted' = deleted + gone /\ polls' = polls + claims
  /\ history' = Append(history, [action |-> action, result |-> result,
                    creates |-> created', deletes |-> deleted', polls |-> polls'])
  /\ UNCHANGED scenario

Read(action, result) == Step(action, result, 0, 0, 0)
\* Apply the same decision rules as the individual protocol checks to the
\* facts at each boundary. No provider identity or work secret is modelled.
Lost == INSTANCE Session WITH phase <- "recover", calls <- created,
        exists <- TRUE, visible <- FALSE

\* A later cleanup lookup cannot recreate an original poll receipt.
Closed == IF "cancel" \in done THEN {"a"} ELSE {}
Reservation == INSTANCE Queue WITH owner <- "a", retired <- {}, priorEmpty <- {},
               cancelled <- Closed, closed <- Closed, native <- ({"a"} \ Closed),
               phase <- [t \in {"a","b"} |-> IF t = "a" THEN "unknown" ELSE "idle"]
Competitor == IF Reservation!CanRelease("a") \/ Reservation!CanAcquire("b")
              THEN "granted" ELSE "denied"

Fence == INSTANCE Authority WITH desired <- "cancelled",
         active <- (IF "resume" \in done THEN 2 ELSE 1),
         expired <- FALSE, terminal <- FALSE, cleanup <- FALSE, revoked <- FALSE

\* IDs 1 and 4 in Review represent two SHAs for the same repository alias.
Approvals == IF "approve" \in done THEN {1} ELSE {}
Candidate(i) == INSTANCE Review WITH history <- <<1>>, approvals <- Approvals,
                delivery <- i, self <- FALSE
NewHead == IF Fault = "followBranch" THEN 1 ELSE 4

Volume == INSTANCE Workspace WITH storage <- "same", phase <- "replacement",
          restarts <- (IF "restart" \in done THEN 1 ELSE 0),
          preflight <- FALSE, authorized <- FALSE, lateEdit <- FALSE, absent <- FALSE

Hidden ==
  \/ Step("lose-create", "held", 1, 0, 0)
  \/ /\ "lose-create" \in done
     /\ Step("restart", IF "cancel" \in done THEN "blocked" ELSE "held",
             IF Lost!AfterLookup = "fresh" THEN 1 ELSE 0, 0, 0)
  \/ /\ "lose-create" \in done /\ Read("cancel", "blocked")
  \/ /\ {"cancel", "restart"} \subseteq done /\ Step("reveal", "cancelled", 0, 1, 0)

Claim ==
  \/ Step("crash-after-poll", "queued", 1, 0, 1)
  \/ /\ "crash-after-poll" \in done /\ Read("restart", "held")
  \/ /\ "restart" \in done /\ Read("compete", Competitor)
  \/ /\ "compete" \in done /\ Step("cancel", "stopped", 0, 2, 0)
  \/ /\ "cancel" \in done /\ Read("compete-again", Competitor)

\* The first session already exists. The second create is in flight when
\* cancellation is saved. Its acknowledgement conveys no new authority.
Cancel ==
  \/ Step("pause", "closed", 0, 1, 0)
  \/ /\ "pause" \in done /\ Step("resume", "in-flight", 1, 0, 0)
  \/ /\ "resume" \in done /\ Read("cancel", IF Fence!Grant(2) THEN "authorized" ELSE "fenced")
  \/ /\ "cancel" \in done /\ Step("release-reply", "cancelled", 0, 1, 0)

\* Candidate A has been fetched by the reviewer. Advancing the branch to B
\* commutes with the decision on A. The final result must still identify A.
ReviewJourney ==
  \/ Read("advance", "new-head")
  \/ Read("approve", "original-approved")
  \/ /\ {"advance", "approve"} \subseteq done
     /\ Step("submit-new", IF Candidate(NewHead)!Approved THEN "accepted" ELSE "rejected", 0, 1, 0)
  \/ /\ "submit-new" \in done /\ Step("submit-original", IF Candidate(1)!Approved THEN "original-delivered" ELSE "rejected", 0, 1, 0)

PodJourney ==
  \/ Read("delete-pod", "gated-same-volume")
  \/ /\ "delete-pod" \in done /\ Read("restart", IF Volume!Recover THEN "same-execution" ELSE "held")
  \/ /\ "restart" \in done /\ Read("crash-connector", "failed")
  \/ /\ "crash-connector" \in done /\ Read("recover", IF Volume!Recover THEN "preserved" ELSE "held")

Next == CASE scenario = "create" -> Hidden
          [] scenario = "claim" -> Claim
          [] scenario = "cancel" -> Cancel
          [] scenario = "review" -> ReviewJourney
          [] scenario = "workspace" -> PodJourney
Spec == Init /\ [][Next]_vars
Complete == Len(history) = IF scenario = "claim" THEN 5 ELSE 4
Safe == /\ created <= 1 /\ polls <= 1
        /\ \A i \in 1..Len(history) :
             /\ (history[i].action = "submit-new" => history[i].result = "rejected")
             /\ history[i].result \notin {"granted", "authorized"}
Export == IF Complete THEN PrintT(ToJson([scenario |-> scenario, steps |-> ToJson(history)]))
          ELSE TRUE
=============================================================================
