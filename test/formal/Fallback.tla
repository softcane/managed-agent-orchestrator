---------------------------- MODULE Fallback ----------------------------
EXTENDS Naturals, TLC, Json
CONSTANT Fault
VARIABLES source, policy, attempt, shutdown, cancelled, expired, effect,
          topic, grant, edited, checkpoint, started
vars == <<source, policy, attempt, shutdown, cancelled, expired, effect,
          topic, grant, edited, checkpoint, started>>

Providers == {"openai", "anthropic"}
Dest == CHOOSE provider \in Providers : provider # source

\* The admitted destination and attempt bound are independent of later catalog
\* edits. Zero denotes the absence of a fallback policy.
Init ==
  /\ source \in Providers /\ policy \in {0, 2, 3} /\ attempt \in 1..3
  /\ shutdown = "running" /\ cancelled = FALSE /\ expired = FALSE
  /\ effect \in {"settled", "replyUnknown", "deliveryUnknown", "retiredReplyUnknown", "supersededDeliveryUnknown"}
  /\ topic \in {"none", "message", "result", "workspace", "dependency"}
  /\ grant \in BOOLEAN
  /\ edited = FALSE /\ checkpoint = "" /\ started = ""

\* Decisions use durable observations. A closed attempt may still retain its
\* resources, and closing an attempt does not account for pending actions.
Closed == shutdown = "closed" /\ ~cancelled
NeedsPermission == topic # "none"
NoData == NeedsPermission /\ ~grant
Denial ==
  CASE ~Closed /\ (Fault # "unfenced" \/ shutdown = "running") -> "recovery_shutdown_unverified"
    [] policy = 0 /\ Fault # "unauthorized" -> "fallback_disabled"
    [] policy # 0 /\ attempt >= policy /\ Fault # "unbounded" -> "execution_attempts_exhausted"
    [] NoData /\ topic \in {"workspace", "dependency"} /\ Fault # "disclose" -> "recovery_data_denied"
    [] effect # "settled" /\ Fault # "forgetEffect" -> "recovery_effect_unresolved"
    [] NoData /\ Fault # "disclose" -> "recovery_data_denied"
    [] OTHER -> ""

ObserveShutdown ==
  /\ checkpoint = ""
  /\ shutdown' \in
       CASE shutdown = "running" -> {"stopping", "closedWithoutStop"}
         [] shutdown = "stopping" -> {"retained", "closed"}
         [] shutdown = "retained" -> {"closed"}
         [] OTHER -> {}
  /\ UNCHANGED <<source, policy, attempt, cancelled, expired, effect, topic, grant, edited, checkpoint, started>>

Settle ==
  /\ checkpoint = "" /\ effect # "settled" /\ effect' = "settled"
  /\ UNCHANGED <<source, policy, attempt, shutdown, cancelled, expired, topic, grant, edited, checkpoint, started>>

Cancel ==
  /\ ~cancelled /\ cancelled' = TRUE
  /\ UNCHANGED <<source, policy, attempt, shutdown, expired, effect, topic, grant, edited, checkpoint, started>>

Expire ==
  /\ ~expired /\ expired' = TRUE
  /\ UNCHANGED <<source, policy, attempt, shutdown, cancelled, effect, topic, grant, edited, checkpoint, started>>

EditCatalog ==
  /\ ~edited /\ edited' = TRUE
  /\ UNCHANGED <<source, policy, attempt, shutdown, cancelled, expired, effect, topic, grant, checkpoint, started>>

SaveCheckpoint ==
  /\ checkpoint = "" /\ Denial = "" /\ ~expired
  /\ checkpoint' = IF Fault = "reread" /\ edited THEN "unapproved" ELSE Dest
  /\ UNCHANGED <<source, policy, attempt, shutdown, cancelled, expired, effect, topic, grant, edited, started>>

Dispatch ==
  /\ started = "" /\ ~expired /\ ~cancelled
  /\ (checkpoint # "" \/ (Fault = "noCheckpoint" /\ Denial = ""))
  /\ started' = IF checkpoint # "" THEN checkpoint ELSE Dest
  /\ UNCHANGED <<source, policy, attempt, shutdown, cancelled, expired, effect, topic, grant, edited, checkpoint>>

Next == ObserveShutdown \/ Settle \/ Cancel \/ Expire \/ EditCatalog \/ SaveCheckpoint \/ Dispatch
Spec == Init /\ [][Next]_vars
Approved == Denial = "" => policy # 0
Fenced == Denial = "" => Closed
WithinLimit == Denial = "" => attempt < policy
Accounted == Denial = "" => effect = "settled"
DataAllowed == Denial = "" => ~NoData
FrozenDestination == checkpoint # "" => checkpoint = Dest
DispatchUsesCheckpoint == started # "" => started = checkpoint
NoOpenAIToAnthropic == ~(source = "openai" /\ started = "anthropic")
NoAnthropicToOpenAI == ~(source = "anthropic" /\ started = "openai")

\* Export the inputs to the Go decision and projection before checkpointing.
Export ==
  IF checkpoint = "" /\ started = "" /\ ~edited /\ ~expired THEN
    PrintT(ToJson([source |-> source, policy |-> policy, attempt |-> attempt,
      shutdown |-> shutdown, cancelled |-> cancelled, effect |-> effect,
      topic |-> topic, grant |-> grant, denial |-> Denial]))
  ELSE TRUE
=========================================================================
