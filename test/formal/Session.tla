---------------------------- MODULE Session ----------------------------
EXTENDS Naturals, TLC, Json
CONSTANT Fault
VARIABLES phase, calls, exists, visible
vars == <<phase, calls, exists, visible>>
Init == /\ phase = "fresh" /\ calls = 0 /\ exists = FALSE /\ visible = FALSE

\* A single execution with no reusable provider session. Only the original
\* activity that successfully saved the intent may issue the create.
Intent == /\ phase = "fresh" /\ phase' = "ready"
          /\ UNCHANGED <<calls, exists, visible>>
Create == /\ phase = "ready" /\ calls' = calls + 1
          /\ exists' \in {TRUE, FALSE} /\ (exists => exists')
          /\ phase' = "waiting" /\ UNCHANGED visible
Crash == /\ phase \in {"ready", "waiting"} /\ phase' = "recover"
         /\ UNCHANGED <<calls, exists, visible>>
Respond == /\ phase = "waiting" /\ exists /\ phase' = "running"
           /\ UNCHANGED <<calls, exists, visible>>
Publish == /\ exists /\ visible' = TRUE /\ UNCHANGED <<phase, calls, exists>>
AfterLookup == IF visible THEN "running"
               ELSE IF Fault = "retry" THEN "fresh" ELSE "held"
Lookup == /\ phase = "recover"
          /\ phase' = AfterLookup
          /\ UNCHANGED <<calls, exists, visible>>
Next == Intent \/ Create \/ Crash \/ Respond \/ Publish \/ Lookup
Spec == Init /\ [][Next]_vars /\ WF_vars(Lookup)
Once == calls <= 1
Evidence == phase = "running" => exists
Resolve == (phase = "recover") ~> (phase \in {"running", "held"})
NeverFound == ~(phase = "recover" /\ visible)
Export == PrintT(ToJson([phase |-> phase, visible |-> visible, calls |-> calls,
                         exists |-> exists]))
========================================================================
