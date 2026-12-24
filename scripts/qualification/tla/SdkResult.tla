------------------------------ MODULE SdkResult ------------------------------
(* What an SDK on kairod gives back (docs/verification-model.ja.md, stage
   2): the result of the run kairod made or checked a submission with, a
   child workflow's result to its parent, and a finished child's result to
   its parent's replay. The SDK keeps the generation kairod answered with;
   between that answer and the result, the run of the id may finish, its
   retention end, and another run of the id be made (ADR 0103, decision 2).

   As RunTree, it judges KairoDomain's properties on facts against the
   truth (which run each submission made or checked; the result kept for
   each run: its input, here a value told apart from others'), never read
   off the SDK's state. The interleavings are those an SDK on kairod has:
   kairod's answer to a submission held on its way (an HTTP proxy), the
   time passing, and runs of the id made by others.

   Each rule the SDKs follow now is a constant; FALSE brings back a fault
   found in the ADR 0103 reviews (section 10 of the document):
     SubmitGenKept      6  a run's result is of the generation kairod
                           answered its submission with
     ChildGenKept      12  a child workflow's result is of the child run
                           kairod answered the parent's submission with
     FinishedChildTaken 14 a finished child reached by its parent's
                           replay gives its kept result (not taken for
                           a run another process drives)
   and kairod's rules of ADR 0105 (a workflow resumed past its retention):
     ClaimChecksAge        no drive is handed to a workflow started more
                           than the retention ago
     SubmitChecksAge       a parent's submission that would make a new run
                           is refused once the parent started more than the
                           retention ago (its calls' records may be gone)
   The truth these are judged against does not use them: a parent is old
   once the retention passed after it started (a fact of the time), and a
   call of an old parent whose run is not there may be one made before.
   The retention (IdempotencyTTL) is one, fixed for the whole behaviour:
   the model checks ADR 0105 under its premise that the period does not
   change while a workflow lives (a period extended lets a call whose
   record went under the old one be made again, outside its guarantee),
   and with markers kept (a positive period, a tier that keeps them).

   Two scenarios (Scenario), each small:
     "run"    submitters run workflow W (id "w", an echo: its result is
              its input); a submission's answer may be held (run with
              hold), and released later.
     "child"  parent P (id "p") makes child workflow C (id "c", an echo of
              "x") and waits for signal "go"; the signal makes P's replay
              reach C again. The answer to P's submission of C may be held.
   Around them: elapse (the retention of the finished runs ends), and runs
   of the id made by others: run by another submitter (finished), or raw
   (made, not driven), with input "other", so that each run's result is
   told apart from the others'. *)
EXTENDS KairoDomain, Naturals, FiniteSets

CONSTANTS SubmitGenKept, ChildGenKept, FinishedChildTaken, ClaimChecksAge, SubmitChecksAge, Scenario

Subs == {1, 2}
MaxGen == 2

None == [gen |-> 0, st |-> "none", in |-> "none", exp |-> FALSE]

VARIABLES
    \* kairod: the run of W's id, of C's id (gen, state: waiting or done,
    \* input), P's state
    w, c, p,
    \* the submissions: pc idle/held/done, the generation answered
    subs,
    \* the truth: the input of each run (its kept result), by generation;
    \* counters; once-only steps
    keptW, keptC, lastW, lastC, env,
    \* the facts
    returns, reaches, responses,
    \* the effects: how many times C's function ran, by generation
    effects,
    op

vars == <<w, c, p, subs, keptW, keptC, lastW, lastC, env, returns, reaches, responses, effects, op>>

Init ==
    /\ w = None /\ c = None
    /\ p = "none"
    /\ subs = [s \in Subs |-> [pc |-> "idle", gen |-> 0, id |-> "none", in |-> "none", refused |-> FALSE]]
    /\ keptW = [g \in 1..MaxGen |-> "none"] /\ keptC = [g \in 1..MaxGen |-> "none"]
    /\ lastW = 0 /\ lastC = 0 /\ env = {}
    /\ returns = {} /\ reaches = {} /\ responses = {}
    /\ effects = [g \in 1..MaxGen |-> 0]
    /\ op = <<"init", Scenario>>

Found(r) == r.st # "none" /\ ~r.exp

\* P started before the retention passed (a fact of the time, set by
\* Elapse): its calls' records may be gone from now on.
Old == "p-old" \in env

\* The runs of C's id P's submissions made (their request "x"; the runs of
\* its id made by others have "other").
ByP == {g \in 1..MaxGen : keptC[g] = "x"}

----------------------------------------------------------------------------
(* Scenario "run". *)

\* What the SDK gives back for submission s once kairod's answer reached it:
\* the run of W's id there now, judged against the generation answered.
RunResult(s) ==
    LET q == subs[s]
    IN IF q.refused THEN [value |-> "refused", from |-> q.gen]
       ELSE IF SubmitGenKept /\ w.gen # q.gen THEN [value |-> "lost", from |-> q.gen]
       ELSE IF w.exp THEN [value |-> "lost", from |-> q.gen]  \* its result no longer kept
       ELSE [value |-> w.in, from |-> w.gen]

\* Why the result of the run of r's id answered with generation g is lost:
\* another run of the id in its place, or none (its retention ended).
LostWhy(r, g) == IF r.gen # g THEN "replaced" ELSE "not-kept"

\* What the truth allows as the result of submission q of W: refused, when
\* the run there was another request's; else the kept result of the run it
\* was answered with, or "lost" once that run was replaced or its retention
\* ended.
RunAllowed(q) ==
    IF q.refused THEN {Answer("refused", "request")}
    ELSE {Answer("ok", keptW[q.gen])} \cup (IF w.gen # q.gen \/ w.exp THEN {Answer("lost", LostWhy(w, q.gen))} ELSE {})

AnswerOf(r) == CASE r.value = "lost" -> Answer("lost", "")
                 [] r.value = "refused" -> Answer("refused", "request")
                 [] OTHER -> Answer("ok", r.value)

\* The result returned to s: it is of the run s was answered with.
Return(s, r) ==
    LET q == subs[s]
        a == IF r.value = "lost" THEN Answer("lost", LostWhy(w, q.gen)) ELSE AnswerOf(r)
    IN /\ returns' = IF a.kind = "ok" THEN returns \cup {[op |-> "result", target |-> Run("w", q.gen), applied |-> Run("w", r.from)]}
                     ELSE returns
       /\ responses' = responses \cup {[op |-> "run", kind |-> a.kind, reason |-> a.reason, allowed |-> RunAllowed(q)]}

\* A submitter runs W with input: kairod answers with the run of W's id
\* there (existing; refused if it was made for another request) or makes
\* one; the SDK drives it (an echo finishes at once) and gives back its
\* result, unless the answer is held on its way.
RunW(s, in, hold) ==
    /\ Scenario = "run"
    /\ subs[s].pc = "idle"
    /\ ~Found(w) => lastW < MaxGen
    /\ LET made == ~Found(w)
           g == IF made THEN lastW + 1 ELSE w.gen
           refused == ~made /\ w.in # in
           \* made: driven by its submitter once the answer reaches it
           w1 == IF made THEN [gen |-> g, st |-> IF hold THEN "waiting" ELSE "done", in |-> in, exp |-> FALSE] ELSE w
           q == [pc |-> IF hold THEN "held" ELSE "done", gen |-> g, id |-> "w", in |-> in, refused |-> refused]
       IN /\ w' = IF ~hold /\ ~made /\ ~refused /\ w.st = "waiting" THEN [w EXCEPT !.st = "done"] ELSE w1
          /\ lastW' = IF made THEN g ELSE lastW
          /\ keptW' = IF made THEN [keptW EXCEPT ![g] = in] ELSE keptW
          /\ subs' = [subs EXCEPT ![s] = q]
          /\ IF hold
             THEN UNCHANGED <<returns, responses>>
             ELSE LET r == IF refused THEN [value |-> "refused", from |-> g]
                           ELSE [value |-> w1.in, from |-> w1.gen]
                  IN /\ returns' = IF refused THEN returns
                                   ELSE returns \cup {[op |-> "result", target |-> Run("w", g), applied |-> Run("w", r.from)]}
                     /\ responses' = responses \cup
                           {[op |-> "run", kind |-> AnswerOf(r).kind, reason |-> AnswerOf(r).reason,
                             allowed |-> IF refused THEN {Answer("refused", "request")} ELSE {Answer("ok", in)}]}
    /\ op' = <<"run", s, "w", in, hold>>
    /\ UNCHANGED <<c, p, keptC, lastC, env, reaches, effects>>

\* The held answer reaches the SDK: it gives back the result.
ReleaseW(s) ==
    /\ Scenario = "run"
    /\ subs[s].pc = "held"
    /\ subs' = [subs EXCEPT ![s].pc = "done"]
    /\ Return(s, RunResult(s))
    \* a run waiting there that the SDK goes on with is driven to its end
    /\ w' = IF w.st = "waiting" /\ RunResult(s).value \notin {"lost", "refused"} THEN [w EXCEPT !.st = "done"] ELSE w
    /\ op' = <<"release", s>>
    /\ UNCHANGED <<c, p, keptW, keptC, lastW, lastC, env, reaches, effects>>

----------------------------------------------------------------------------
(* Scenario "child". *)

\* The parent's drive takes child C's result, the child's submission
\* answered with generation g: a finished child of g gives its kept result;
\* another run of C's id there is not this one's; a waiting one is driven
\* (an echo of its input).
ChildTake(g) ==
    IF subs[1].refused THEN [took |-> "refused", value |-> "none", from |-> g, drove |-> FALSE]
    ELSE IF ChildGenKept /\ c.gen # g THEN [took |-> "lost", value |-> "none", from |-> g, drove |-> FALSE]
    ELSE IF c.exp THEN [took |-> "lost", value |-> "none", from |-> g, drove |-> FALSE]  \* no longer kept
    ELSE IF c.st = "done" THEN
        IF FinishedChildTaken THEN [took |-> "result", value |-> c.in, from |-> c.gen, drove |-> FALSE]
        ELSE [took |-> "error", value |-> "none", from |-> c.gen, drove |-> FALSE]
    ELSE [took |-> "result", value |-> c.in, from |-> c.gen, drove |-> TRUE]

\* What the truth allows the parent's drive to take for the child answered
\* with g: its kept result, or "lost" once that run was replaced.
ChildAllowed(g) ==
    \* a run of C's id made by others is a run of its own (no parent): the
    \* parent's submission of it is refused for its parent
    IF keptC[g] # "x" THEN {Answer("refused", "parent")}
    ELSE {Answer("ok", keptC[g])} \cup (IF c.gen # g \/ c.exp THEN {Answer("lost", LostWhy(c, g))} ELSE {})

\* The parent's drive takes the result t of the child answered with g, and
\* goes on: to wait for "go" (first), or to its end (after the signal).
Took(g, t, replay, extra) ==
    LET a == CASE t.took = "result" -> Answer("ok", t.value)
               [] t.took = "lost" -> Answer("lost", LostWhy(c, g))
               [] t.took = "refused" -> Answer("refused", "parent")
               [] OTHER -> Answer("error", "driven elsewhere")
        ranNow == t.drove
    IN /\ c' = IF ranNow THEN [c EXCEPT !.st = "done"] ELSE c
       /\ effects' = IF ranNow THEN [effects EXCEPT ![c.gen] = @ + 1] ELSE effects
       /\ responses' = responses \cup extra \cup {[op |-> "child", kind |-> a.kind, reason |-> a.reason, allowed |-> ChildAllowed(g)]}
       /\ returns' = IF t.took = "result"
                     THEN returns \cup {[op |-> "result", target |-> Run("c", g), applied |-> Run("c", t.from)]}
                     ELSE returns
       \* a replay that reached C of its own run (the one P made, with the
       \* same request), finished then
       /\ reaches' = IF replay /\ c.gen = subs[1].gen /\ c.in = "x"
                     THEN reaches \cup {[run |-> Run("c", g), finished |-> (c.gen = g /\ c.st = "done"), kept |-> keptC[g],
                                         took |-> t.took, value |-> t.value, effects |-> (IF ranNow THEN 1 ELSE 0)]}
                     ELSE reaches
       /\ p' = IF t.took = "result" THEN (IF replay THEN "done" ELSE "waiting") ELSE "stuck"

\* P's submission of child C: kairod answers with the run of C's id there
\* (existing) or makes one.
ChildAnswer == IF Found(c) THEN c.gen ELSE lastC + 1

\* P runs: its drive submits child C (the answer may be held), takes its
\* result, and waits for "go".
StartP(hold) ==
    /\ Scenario = "child"
    /\ p = "none" /\ subs[1].pc = "idle"
    /\ LET made == ~Found(c)
           g == ChildAnswer
       IN /\ made => lastC < MaxGen
          /\ lastC' = IF made THEN g ELSE lastC
          /\ keptC' = IF made THEN [keptC EXCEPT ![g] = "x"] ELSE keptC
          /\ IF hold
             THEN /\ c' = IF made THEN [gen |-> g, st |-> "waiting", in |-> "x", exp |-> FALSE] ELSE c
                  /\ subs' = [subs EXCEPT ![1] = [pc |-> "held", gen |-> g, id |-> "c", in |-> "x", refused |-> ~made /\ c.in # "x"]]
                  /\ p' = "held"
                  /\ UNCHANGED <<returns, reaches, responses, effects>>
             ELSE IF ~made /\ c.in # "x"
             \* a run of its own there (Squat): refused for its parent, P's
             \* drive stops at its first call
             THEN /\ subs' = [subs EXCEPT ![1] = [pc |-> "done", gen |-> g, id |-> "c", in |-> "x", refused |-> TRUE]]
                  /\ responses' = responses \cup {[op |-> "child", kind |-> "refused", reason |-> "parent", allowed |-> ChildAllowed(g)]}
                  /\ p' = "stuck"
                  /\ UNCHANGED <<c, returns, reaches, effects>>
             ELSE /\ subs' = [subs EXCEPT ![1] = [pc |-> "done", gen |-> g, id |-> "c", in |-> "x", refused |-> FALSE]]
                  \* made now: waiting, then driven by the take
                  /\ LET c1 == IF made THEN [gen |-> g, st |-> "waiting", in |-> "x", exp |-> FALSE] ELSE c
                     IN /\ c' = [c1 EXCEPT !.st = "done"]
                        /\ effects' = IF c1.st = "waiting" THEN [effects EXCEPT ![g] = @ + 1] ELSE effects
                        /\ responses' = responses \cup {[op |-> "child", kind |-> "ok", reason |-> c1.in, allowed |-> {Answer("ok", "x")}]}
                        /\ returns' = returns \cup {[op |-> "result", target |-> Run("c", g), applied |-> Run("c", c1.gen)]}
                        /\ p' = "waiting"
                        /\ UNCHANGED reaches
    /\ op' = <<"start-p", hold>>
    /\ UNCHANGED <<w, keptW, lastW, env>>

\* The held answer to P's submission of C reaches the SDK: P's drive takes
\* C's result.
ReleaseC ==
    /\ Scenario = "child"
    /\ subs[1].pc = "held" /\ p = "held"
    /\ subs' = [subs EXCEPT ![1].pc = "done"]
    /\ Took(subs[1].gen, ChildTake(subs[1].gen), FALSE, {})
    /\ op' = <<"release", 1>>
    /\ UNCHANGED <<w, keptW, keptC, lastW, lastC, env>>

\* "go" reaches P: its replay submits C again (kairod answers with the run of
\* C's id there) and takes its result.
\* What the truth allows when kairod is asked for P's drive (a claim): none
\* once P is old (ADR 0105, decision 2).
ClaimAllowed == IF Old THEN {Answer("expired", "")} ELSE {Answer("granted", "")}

\* What the truth allows P's replay to get when its submission of C reaches
\* kairod: C's run there answers as any child (ChildAllowed); none there,
\* P old, it may be one made before, its record gone: it is not made again
\* (ADR 0105, decision 3). (P within its retention finds C: whatever P
\* made finished after P started, and is kept.)
ReplayAllowed == IF Found(c) THEN ChildAllowed(c.gen)
                 ELSE IF Old THEN {Answer("expired", "")} ELSE {}

\* P's replay's submission of C reaches kairod (extra: the claim's response,
\* when in the same step).
ReplayC(extra) ==
    IF Found(c)
    THEN LET t == IF c.in # "x" THEN [took |-> "refused", value |-> "none", from |-> c.gen, drove |-> FALSE]
                  ELSE ChildTake(c.gen)
         IN /\ Took(c.gen, t, TRUE, extra)
            /\ UNCHANGED <<keptC, lastC>>
    ELSE IF SubmitChecksAge /\ Old
    THEN \* refused: nothing made; P stops, running
         /\ responses' = responses \cup extra \cup {[op |-> "child", kind |-> "expired", reason |-> "", allowed |-> ReplayAllowed]}
         /\ p' = "stuck"
         /\ UNCHANGED <<c, keptC, lastC, returns, reaches, effects>>
    ELSE \* made anew, and driven: C's function runs (again)
         LET g == lastC + 1
         IN /\ lastC < MaxGen
            /\ c' = [gen |-> g, st |-> "done", in |-> "x", exp |-> FALSE]
            /\ lastC' = g /\ keptC' = [keptC EXCEPT ![g] = "x"]
            /\ effects' = [effects EXCEPT ![g] = @ + 1]
            /\ responses' = responses \cup extra \cup {[op |-> "child", kind |-> "ok", reason |-> "x", allowed |-> ReplayAllowed]}
            /\ returns' = returns \cup {[op |-> "result", target |-> Run("c", g), applied |-> Run("c", g)]}
            /\ p' = "done"
            /\ UNCHANGED reaches

\* P's signal comes: kairod is asked for P's drive. Granted, P's replay
\* submits C again, at once or (hold) held before it reaches kairod.
SignalP(hold) ==
    /\ Scenario = "child"
    /\ p = "waiting"
    /\ LET refused == ClaimChecksAge /\ Old
           claim == {[op |-> "claim", kind |-> IF refused THEN "expired" ELSE "granted", reason |-> "", allowed |-> ClaimAllowed]}
       IN IF refused
          THEN /\ responses' = responses \cup claim
               /\ p' = "stuck"
               /\ UNCHANGED <<c, keptC, lastC, returns, reaches, effects>>
          ELSE IF hold
          THEN /\ responses' = responses \cup claim
               /\ p' = "replaying"
               /\ UNCHANGED <<c, keptC, lastC, returns, reaches, effects>>
          ELSE ReplayC(claim)
    /\ op' = <<"signal", hold>>
    /\ UNCHANGED <<w, subs, keptW, lastW, env>>

\* The held submission of P's replay reaches kairod.
ReleaseReplay ==
    /\ Scenario = "child"
    /\ p = "replaying"
    /\ ReplayC({})
    /\ op' = <<"release-replay">>
    /\ UNCHANGED <<w, subs, keptW, lastW, env>>

Elapse ==
    /\ "elapse" \notin env
    /\ (w.st = "done" /\ ~w.exp) \/ (c.st = "done" /\ ~c.exp)
    /\ w' = IF w.st = "done" THEN [w EXCEPT !.exp = TRUE] ELSE w
    /\ c' = IF c.st = "done" THEN [c EXCEPT !.exp = TRUE] ELSE c
    \* P, started, is older than the retention from now on (ADR 0049)
    /\ env' = env \cup {"elapse"} \cup (IF p # "none" THEN {"p-old"} ELSE {})
    /\ op' = <<"elapse">>
    /\ UNCHANGED <<p, subs, keptW, keptC, lastW, lastC, returns, reaches, responses, effects>>

\* Another submitter runs the id once its run expired: a later run, driven
\* to its end (an echo of "other").
Other(id) ==
    /\ "other" \notin env
    /\ LET r == IF id = "w" THEN w ELSE c
           last == IF id = "w" THEN lastW ELSE lastC
           g == last + 1
           r2 == [gen |-> g, st |-> "done", in |-> "other", exp |-> FALSE]
       IN /\ r.st # "none" /\ r.exp /\ last < MaxGen
          /\ IF id = "w" THEN /\ w' = r2 /\ lastW' = g /\ keptW' = [keptW EXCEPT ![g] = "other"]
                              /\ UNCHANGED <<c, lastC, keptC, effects>>
             ELSE /\ c' = r2 /\ lastC' = g /\ keptC' = [keptC EXCEPT ![g] = "other"]
                  /\ effects' = [effects EXCEPT ![g] = @ + 1]
                  /\ UNCHANGED <<w, lastW, keptW>>
    /\ env' = env \cup {"other"}
    /\ op' = <<"other", id>>
    /\ UNCHANGED <<p, subs, returns, reaches, responses>>

\* A run of its own at C's id, made by others before P ever calls C (the
\* call's id is P's id and the call's place in it): P's submission of C is
\* refused for its parent from its first call. The SDK is told only that,
\* as when the id was taken after an earlier child's retention ended.
Squat ==
    /\ Scenario = "child"
    /\ p = "none" /\ c.st = "none" /\ "other" \notin env
    /\ lastC < MaxGen
    /\ c' = [gen |-> lastC + 1, st |-> "done", in |-> "other", exp |-> FALSE]
    /\ lastC' = lastC + 1
    /\ keptC' = [keptC EXCEPT ![lastC + 1] = "other"]
    /\ effects' = [effects EXCEPT ![lastC + 1] = @ + 1]
    /\ env' = env \cup {"other", "squat"}
    /\ op' = <<"squat">>
    /\ UNCHANGED <<w, keptW, lastW, p, subs, returns, reaches, responses>>

\* Another process drives the run of the id waiting there (running the id
\* finds it and drives it): it finishes.
DriveOther(id) ==
    /\ "drive" \notin env
    /\ LET r == IF id = "w" THEN w ELSE c
       IN /\ r.st = "waiting"
          /\ IF id = "w" THEN /\ w' = [w EXCEPT !.st = "done"] /\ UNCHANGED <<c, effects>>
             ELSE /\ c' = [c EXCEPT !.st = "done"] /\ effects' = [effects EXCEPT ![c.gen] = @ + 1]
                  /\ UNCHANGED w
    /\ env' = env \cup {"drive"}
    /\ op' = <<"drive", id>>
    /\ UNCHANGED <<p, subs, keptW, keptC, lastW, lastC, returns, reaches, responses>>

\* A later run of the id made raw, once its run expired: there, not driven.
Raw(id) ==
    /\ "other" \notin env
    /\ LET r == IF id = "w" THEN w ELSE c
           last == IF id = "w" THEN lastW ELSE lastC
           g == last + 1
           r2 == [gen |-> g, st |-> "waiting", in |-> "other", exp |-> FALSE]
       IN /\ r.st # "none" /\ r.exp /\ last < MaxGen
          /\ IF id = "w" THEN /\ w' = r2 /\ lastW' = g /\ keptW' = [keptW EXCEPT ![g] = "other"]
                              /\ UNCHANGED <<c, lastC, keptC>>
             ELSE /\ c' = r2 /\ lastC' = g /\ keptC' = [keptC EXCEPT ![g] = "other"]
                  /\ UNCHANGED <<w, lastW, keptW>>
    /\ env' = env \cup {"other"}
    /\ op' = <<"raw", id>>
    /\ UNCHANGED <<p, subs, returns, reaches, responses, effects>>

Next ==
    \/ \E s \in Subs, hold \in BOOLEAN : RunW(s, "first", hold)
    \/ \E s \in Subs : ReleaseW(s)
    \/ \E hold \in BOOLEAN : StartP(hold)
    \/ ReleaseC \/ \E hold \in BOOLEAN : SignalP(hold)
    \/ ReleaseReplay \/ Elapse \/ Squat
    \/ \E id \in {"w", "c"} : (Other(id) \/ Raw(id) \/ DriveOther(id))

Spec == Init /\ [][Next]_vars
Fairness == WF_vars(ReleaseC) /\ WF_vars(ReleaseReplay) /\ \A s \in Subs : WF_vars(ReleaseW(s))
FairSpec == Spec /\ Fairness

----------------------------------------------------------------------------
(* The properties, KairoDomain's, on this model's facts. *)

ResultIdentity == Identity(returns)
AnswersJustified == Justified(responses)
ResultReused == Reused(reaches)

\* P's run settles: it ends, or stops for an operator on a result lost or
\* refused (a review), once the signal came; before it, it waits for it.
PWait == CASE p = "waiting" -> "signal" [] p = "stuck" -> "review" [] OTHER -> "none"
PStatus == IF p = "done" THEN "completed" ELSE "running"
Progress == [](p \in {"held", "replaying"} => <>(Settled(PStatus, PWait)))

\* A call P made runs once: of the runs of C's id P's submissions made, at
\* most one ran its function, once (no call made again, ADR 0049, 0105).
CallOnce == \A g1, g2 \in ByP : effects[g1] <= 1 /\ (g1 # g2 => effects[g1] = 0 \/ effects[g2] = 0)

\* Witnesses.
NotReturnedAfterARerun == ~(\E r \in responses : r.op = "run" /\ r.kind = "lost" /\ r.reason = "replaced")
NotLostTheRunUnkept == ~(\E r \in responses : r.op = "run" /\ r.kind = "lost" /\ r.reason = "not-kept")
NotReplayedTheChild == ~(\E r \in reaches : r.finished /\ r.took = "result")
NotLostTheChild == ~(\E r \in responses : r.op = "child" /\ r.kind = "lost" /\ r.reason = "replaced")
NotRefusedAnOldResume == ~(\E r \in responses : r.op = "claim" /\ r.kind = "expired")
NotRefusedAfterTheClaim == ~(\E r \in responses : r.op = "child" /\ r.kind = "expired")
NotRefusedTheFirstCall == "squat" \notin env \/ ~(\E r \in responses : r.op = "child" /\ r.kind = "refused")
NotLostTheChildUnkept == ~(\E r \in responses : r.op = "child" /\ r.kind = "lost" /\ r.reason = "not-kept")

=============================================================================
