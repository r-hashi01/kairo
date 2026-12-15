------------------------------ MODULE SdkCallRule ------------------------------
(* Which call-id rule a run without a recorded rule version follows (ADR
   0100). Before the ADR there were two rules:

     OldTS  the TypeScript SDK's: an object is walked by its own keys, so a
            Date is {} (canon "obj"), not its JSON text;
     JSON   the Go, Python and Rust SDKs' (and rule version 1): the input's
            JSON text, so a Date is its ISO string (canon "iso").

   A call id is (canon, n): n counts the earlier calls of the same canon in
   the run (the occurrence number). Workflow W makes two calls in parallel:
   d with a Date and s with the same date's ISO string. Both store the same
   input text ("iso"): the digest (ADR 0099) cannot tell them apart. Which
   of the two reaches its number first is the order (Order).

   Before the upgrade, processes of the family that started the run (Starter)
   made some of the calls, recorded with their ids, and stopped: any subset
   is recorded (a crash between parallel calls). MixedBefore: a process of
   the other family may have made a call too (a cross-language takeover
   before the upgrade).

   After the upgrade, a process of family Driver drives W again: for each
   call it computes an id by the decision rule, or refuses. A record there
   with the same input is taken (its result is used); none: the call is made
   (an effect). The start record tells the family that wrote it (its bytes
   differ by SDK); a call record does not.

   The decision rules (Rule):
     "promote"  a run whose records all match the JSON rule is taken as rule
                version 1, by any SDK; else the TypeScript SDK drives it with
                OldTS, others refuse (ADR 0100 as first proposed).
     "own"      each SDK goes on with its own old rule (no judgement).
     "starter"  the start record's family decides: OldTS (TypeScript only;
                others refuse) or JSON (any SDK) (ADR 0100);
     "json"     every SDK goes on with the JSON rule (one rule for all).

   DriverIsStarter: the run is driven after the upgrade by an SDK of the
   family that started it (one language, say). With it, "own" is ADR 0101:
   the rule of the SDK that drives is the rule the run started with.

   Invariants, on facts:
     NotConfused   a call takes only its own result;
     OnceEach      each call's effect happens at most once. *)
EXTENDS Naturals, FiniteSets

CONSTANTS Rule, MixedBefore, DriverIsStarter

Families == {"ts", "json"}
Calls == {"d", "s"}
Orders == {<<"d", "s">>, <<"s", "d">>}

Canon(rule, c) == IF c = "d" /\ rule = "OldTS" THEN "obj" ELSE "iso"
RuleOf(f) == IF f = "ts" THEN "OldTS" ELSE "JSON"

\* The id of call c under rule, the calls numbered in order ord.
Id(rule, c, ord) ==
    LET before == IF ord[1] = c THEN {} ELSE {ord[1]}
    IN <<Canon(rule, c), Cardinality({b \in before : Canon(rule, b) = Canon(rule, c)})>>

VARIABLES starter, order, driver, records, made, took, refused, done

vars == <<starter, order, driver, records, made, took, refused, done>>

Init ==
    /\ starter \in Families
    /\ order \in Orders
    /\ driver \in IF DriverIsStarter THEN {starter} ELSE Families
    \* Before the upgrade: a subset of the calls recorded, each by the
    \* starter's family (or, MixedBefore, either family).
    /\ \E rec \in SUBSET Calls, by \in [Calls -> Families] :
          /\ \A c \in rec : MixedBefore \/ by[c] = starter
          /\ records = {[id |-> Id(RuleOf(by[c]), c, order), call |-> c, input |-> "iso"] : c \in rec}
          /\ made = [c \in Calls |-> IF c \in rec THEN 1 ELSE 0]
    /\ took = {}
    /\ refused = FALSE
    /\ done = {}

\* What a record lets a reader check: that its id's canon is the JSON canon
\* of its stored input ("iso"). Its occurrence number cannot be checked from
\* the record: it depends on the calls made before it, in an order (of
\* parallel calls) the records do not keep.
Consistent == \A r \in records : r.id[1] = "iso"

\* The rule the driver follows for this run, or "refuse".
Decided ==
    CASE Rule = "promote" ->
            IF Consistent THEN "JSON" ELSE IF driver = "ts" THEN "OldTS" ELSE "refuse"
      [] Rule = "own" -> RuleOf(driver)
      [] Rule = "json" -> "JSON"
      [] Rule = "starter" ->
            IF starter = "json" THEN "JSON" ELSE IF driver = "ts" THEN "OldTS" ELSE "refuse"

Reach(c) ==
    /\ ~refused /\ c \notin done
    /\ IF Decided = "refuse"
       THEN /\ refused' = TRUE
            /\ UNCHANGED <<records, made, took, done>>
       ELSE LET id == Id(Decided, c, order)
                found == {r \in records : r.id = id}
            IN /\ IF found # {}
                  THEN /\ took' = took \cup {[call |-> c, of |-> (CHOOSE r \in found : TRUE).call]}
                       /\ UNCHANGED <<records, made>>
                  ELSE /\ records' = records \cup {[id |-> id, call |-> c, input |-> "iso"]}
                       /\ made' = [made EXCEPT ![c] = @ + 1]
                       /\ UNCHANGED took
               /\ done' = done \cup {c}
               /\ UNCHANGED refused
    /\ UNCHANGED <<starter, order, driver>>

Next == \E c \in Calls : Reach(c)

Spec == Init /\ [][Next]_vars

NotConfused == \A t \in took : t.of = t.call
OnceEach == \A c \in Calls : made[c] <= 1
Safe == NotConfused /\ OnceEach

\* For the positive witness: the run finished without refusing.
NotFinished == ~(done = Calls)
=============================================================================
