--------------------------- MODULE SdkResubmitWake ---------------------------
(* What a resubmission of a code workflow's run id may change through kairod,
   and when (ADR 0099, decision 2: a refused resubmission changes nothing of
   the run it found; ADR 0062: a call or child whose parent's replay has not
   reached it does not go on; ADR 0059: a drive handed back without retry
   waits for something to wake it).

   kairod's submit, finding the run (engine/shard.go, startRun), wakes it in
   the same operation: a parked drive is made claimable again (driveReady)
   and a recovered, unreached call or child is marked reached and recovered
   (EvRecover: its work in flight is issued again). The SDK checks the
   request against the run's start information only after that, with a
   second operation (GET ?input=true). The rules compared (the constant Rule):

     "A"   today: the submit wakes, before the check.
     "B"   the submit changes nothing; once the SDK's check matched, another
           operation wakes the run of the generation the submit found (none
           if another generation is there).
     "Bp"  as B, but the wake is of whatever run of the id is there.
     "C"   kairod checks the submitted request against the start information
           in the submit itself (one operation) and wakes only on a match; a
           mismatch is refused there, nothing changed.
     "N"   nothing wakes a run on a resubmission (to show a wake is needed).

   SameGen: the SDK's check is of the generation the submit found (ADR 0099,
   decision 5). FALSE, of whatever run of the id is there: to show the
   verdict invariants find a check that is wrong (not a candidate).

   The model keeps three things apart, as SdkRunIdentity does. The rule is
   how the implementation decides. What happened is recorded as facts: each
   change a submission made to a run (which run, which generation, what),
   each verdict on a submission, each effect of the call. The invariants
   judge the facts against the truth (each generation's start request),
   never through the rule. A change made by a submission's first operation
   counts against it when a later operation refuses it.

   Workflow W (id "w") calls C (an action, a real effect) with input "a",
   then completes with C's result. Run 1 of W started with input "x" and has
   made C; at the start its drive is ready or parked (handed back without
   retry: suspended, or stopped for a reason of its own), and C is running
   (its action in flight) or done. With "b" in CallInputs, C's slot may
   hold a call made with "b" (a call-id collision, ADR 0049, 0065).
   Around it:
     submit, check, wake  two outside submitters send W's id with an input of
                    OutsideInputs (drive: true, as Run and Submit do); a
                    drive of W reaching C sends C's id with parent W and
                    input "a" (no drive). Each submission's operations are
                    separate steps, interleaved with everything else.
     claim, park, reach, after, stop
                    a drive of W: claims the lease when the drive is ready,
                    may hand it back without retry at once (park), reaches
                    C (makes it if none), and then completes W if C is done,
                    or hands the lease back to wait for C (C's end wakes W,
                    mChildDone). A refused reach stops the drive (ADR 0099).
     call-done      C's action returns: C is done, and its parent's drive is
                    woken.
     restart        kairod and the SDK processes restart: drives are lost; W
                    is ready again (a recovered root); C, if running, is
                    unreached and its action is not in flight (ADR 0062).
     cancel, remove run 1 and its tree end and are removed; a submitter may
                    then make run 2 (generations swap under a submission). *)
EXTENDS Naturals, FiniteSets

CONSTANTS Rule, SameGen, CallInputs, OutsideInputs

Gens == {1, 2}
Outside == {1, 2}         \* the outside submitters of W's id
ReachIds == {3, 4}        \* submissions of C's id by a drive of W reaching it
Ids == Outside \cup ReachIds
CallIn == "a"             \* the input W calls C with

NoW == [gen |-> 0, status |-> "none", sin |-> "none", drive |-> "none"]
NoC == [cg |-> 0, status |-> "none", sin |-> "none", unreached |-> FALSE, inflight |-> FALSE]
NoSub == [st |-> "idle", t |-> "none", in |-> "none", seen |-> 0, by |-> 0]
NoDrv == [pc |-> "none", x |-> 0]

VARIABLES
    \* kairod's records: W's run (sin: its start input as recorded; drive:
    \* its drive lease, "claimed+" a claimed one woken since, ready once
    \* handed back), C's run (cg: the generation of W it was made under)
    w, c,
    \* the truth: each generation's start request
    startW, startC, lastGen,
    \* process-local: drives of W by generation; the submissions
    drv, subs, nextR, env,
    \* the facts
    changes, verdicts, effects,
    op

vars == <<w, c, startW, startC, lastGen, drv, subs, nextR, env, changes, verdicts, effects, op>>

Init ==
    /\ \E d \in {"ready", "parked"}, cs \in {"running", "done"}, ci \in CallInputs :
          /\ w = [gen |-> 1, status |-> "running", sin |-> "x", drive |-> d]
          /\ c = [cg |-> 1, status |-> cs, sin |-> ci, unreached |-> FALSE, inflight |-> cs = "running"]
          /\ startC = [g \in Gens |-> IF g = 1 THEN ci ELSE "none"]
          /\ op = <<"init", d, cs, ci>>
    /\ startW = [g \in Gens |-> IF g = 1 THEN "x" ELSE "none"]
    /\ lastGen = 1
    /\ drv = [g \in Gens |-> NoDrv]
    /\ subs = [x \in Ids |-> NoSub]
    /\ nextR = 3
    /\ env = [restarted |-> FALSE, cancelled |-> FALSE]
    /\ changes = {} /\ verdicts = {} /\ effects = {}

Live(g) == w.gen = g /\ w.status = "running"
Woken(d) == CASE d = "parked" -> "ready" [] d = "claimed" -> "claimed+" [] OTHER -> d
Released(d) == IF d = "claimed+" THEN "ready" ELSE "parked"
RowGen(t) == IF t = "W" THEN w.gen ELSE c.cg
Recorded(t) == IF t = "W" THEN w.sin ELSE c.sin
Truth(t, g) == IF g = 0 THEN "none" ELSE IF t = "W" THEN startW[g] ELSE startC[g]

\* ---- waking: what kairod does to the run of an id it is asked to wake ----

\* W's drive is made claimable (driveReady): a parked one is ready again, a
\* claimed one is re-driven once handed back.
WakeW(x) ==
    LET d == Woken(w.drive) IN
    /\ w' = [w EXCEPT !.drive = d]
    /\ changes' = IF d # w.drive
                  THEN changes \cup {[x |-> x, g |-> w.gen, kind |-> IF w.drive = "parked" THEN "unpark" ELSE "pend"]}
                  ELSE changes
    /\ UNCHANGED <<c, effects>>

\* An unreached C is reached and recovered (EvRecover): its action goes out
\* again, an effect.
ReachC(x) ==
    IF c.unreached /\ c.status = "running"
    THEN /\ c' = [c EXCEPT !.unreached = FALSE, !.inflight = TRUE]
         /\ changes' = changes \cup {[x |-> x, g |-> c.cg, kind |-> "reach"]}
         /\ effects' = effects \cup {[g |-> c.cg, by |-> x]}
         /\ UNCHANGED w
    ELSE UNCHANGED <<w, c, changes, effects>>

Wake(t, x) == IF t = "W" THEN WakeW(x) ELSE ReachC(x)

\* ---- submissions ----

\* kairod's submit x of the id of t, with input i, found the run of
\* generation g there.
Found(x, t, i, by, g) ==
    LET sb == [st |-> "submitted", t |-> t, in |-> i, seen |-> g, by |-> by]
        match == Recorded(t) = i
    IN CASE Rule = "A" ->
              /\ subs' = [subs EXCEPT ![x] = sb]
              /\ Wake(t, x)
              /\ UNCHANGED verdicts
         [] Rule = "C" ->
              /\ subs' = [subs EXCEPT ![x] = [sb EXCEPT !.st = IF match THEN "joined" ELSE "refused"]]
              /\ verdicts' = verdicts \cup {[x |-> x, out |-> IF match THEN "match" ELSE "refused", seen |-> g, checked |-> g]}
              /\ IF match THEN Wake(t, x) ELSE UNCHANGED <<w, c, changes, effects>>
         [] OTHER ->
              /\ subs' = [subs EXCEPT ![x] = sb]
              /\ UNCHANGED <<w, c, changes, verdicts, effects>>

\* An outside submitter sends W's id: makes a run if none is there.
SubmitOut(x, i) ==
    /\ subs[x].st = "idle"
    /\ IF w.gen = 0
       THEN /\ lastGen < 2
            /\ LET g == lastGen + 1 IN
               /\ w' = [gen |-> g, status |-> "running", sin |-> i, drive |-> "ready"]
               /\ startW' = [startW EXCEPT ![g] = i]
               /\ lastGen' = g
               /\ subs' = [subs EXCEPT ![x] = [st |-> "created", t |-> "W", in |-> i, seen |-> g, by |-> 0]]
            /\ UNCHANGED <<c, changes, verdicts, effects>>
       ELSE /\ Found(x, "W", i, 0, w.gen)
            /\ UNCHANGED <<startW, lastGen>>
    /\ op' = <<"submit", x, i>>
    /\ UNCHANGED <<startC, drv, nextR, env>>

\* The SDK reads the run of the id now (its generation and start input) and
\* checks the request: of the generation the submit found, and its input.
Check(x) ==
    /\ Rule \in {"A", "B", "Bp", "N"}
    /\ subs[x].st = "submitted"
    /\ LET sb == subs[x]
           cur == RowGen(sb.t)
           match == (~SameGen \/ cur = sb.seen) /\ Recorded(sb.t) = sb.in
           next == IF ~match THEN "refused" ELSE IF Rule \in {"B", "Bp"} THEN "matched" ELSE "joined"
       IN /\ subs' = [subs EXCEPT ![x].st = next]
          /\ verdicts' = verdicts \cup {[x |-> x, out |-> IF match THEN "match" ELSE "refused", seen |-> sb.seen, checked |-> cur]}
          /\ drv' = IF sb.by # 0 /\ drv[sb.by].x = x /\ next # "matched"
                    THEN [drv EXCEPT ![sb.by].pc = IF next = "joined" THEN "at" ELSE "stop"]
                    ELSE drv
    /\ op' = <<"check", x>>
    /\ UNCHANGED <<w, c, startW, startC, lastGen, nextR, env, changes, effects>>

\* B, Bp: the SDK, its check matched, asks kairod to wake the run: of the
\* generation found (B), or whatever is there (Bp).
WakeOp(x) ==
    /\ Rule \in {"B", "Bp"}
    /\ subs[x].st = "matched"
    /\ LET sb == subs[x]
       IN /\ IF Rule = "Bp" \/ RowGen(sb.t) = sb.seen
             THEN Wake(sb.t, x)
             ELSE UNCHANGED <<w, c, changes, effects>>
          /\ subs' = [subs EXCEPT ![x].st = "joined"]
          /\ drv' = IF sb.by # 0 /\ drv[sb.by].x = x THEN [drv EXCEPT ![sb.by].pc = "at"] ELSE drv
    /\ op' = <<"wake", x>>
    /\ UNCHANGED <<startW, startC, lastGen, nextR, env, verdicts>>

\* ---- drives of W ----

Claim(g) ==
    /\ Live(g) /\ w.drive = "ready" /\ drv[g].pc = "none"
    /\ w' = [w EXCEPT !.drive = "claimed"]
    /\ drv' = [drv EXCEPT ![g] = [pc |-> "begin", x |-> 0]]
    /\ op' = <<"claim", g>>
    /\ UNCHANGED <<c, startW, startC, lastGen, subs, nextR, env, changes, verdicts, effects>>

\* The drive of g hands its lease back without retry (release(false)).
Release(g) ==
    /\ w' = IF Live(g) THEN [w EXCEPT !.drive = Released(w.drive)] ELSE w
    /\ drv' = [drv EXCEPT ![g] = NoDrv]

\* It stops for a reason of its own (a version not here, a call-id rule
\* unknown here): parked until something wakes it.
Park(g) ==
    /\ drv[g].pc = "begin"
    /\ Release(g)
    /\ op' = <<"park", g>>
    /\ UNCHANGED <<c, startW, startC, lastGen, subs, nextR, env, changes, verdicts, effects>>

\* Its replay reaches C: makes it, or submits C's id (with parent W).
Reach(g) ==
    /\ drv[g].pc = "begin" /\ Live(g)
    /\ IF c.status = "none"
       THEN /\ c' = [cg |-> g, status |-> "running", sin |-> CallIn, unreached |-> FALSE, inflight |-> TRUE]
            /\ startC' = [startC EXCEPT ![g] = CallIn]
            /\ effects' = effects \cup {[g |-> g, by |-> 0]}
            /\ drv' = [drv EXCEPT ![g].pc = "at"]
            /\ UNCHANGED <<w, subs, nextR, changes, verdicts>>
       ELSE /\ nextR \in ReachIds
            /\ nextR' = nextR + 1
            /\ Found(nextR, "C", CallIn, g, c.cg)
            /\ drv' = [drv EXCEPT ![g] = [pc |-> CASE subs'[nextR].st = "joined" -> "at"
                                                  [] subs'[nextR].st = "refused" -> "stop"
                                                  [] OTHER -> "reach",
                                          x |-> nextR]]
            /\ UNCHANGED startC
    /\ op' = <<"reach", g>>
    /\ UNCHANGED <<startW, lastGen, env>>

\* C reached and of its request: W completes if C is done, or the drive
\* hands its lease back to wait for C.
After(g) ==
    /\ drv[g].pc = "at"
    /\ IF Live(g) /\ c.status = "done" /\ c.cg = g
       THEN /\ w' = [w EXCEPT !.status = "done", !.drive = "none"]
            /\ drv' = [drv EXCEPT ![g] = NoDrv]
       ELSE Release(g)
    /\ op' = <<"after", g>>
    /\ UNCHANGED <<c, startW, startC, lastGen, subs, nextR, env, changes, verdicts, effects>>

\* C refused: the drive stops with the error, without effects (ADR 0099).
Stop(g) ==
    /\ drv[g].pc = "stop"
    /\ Release(g)
    /\ op' = <<"stop", g>>
    /\ UNCHANGED <<c, startW, startC, lastGen, subs, nextR, env, changes, verdicts, effects>>

\* ---- the environment ----

\* C's action returns: C is done, and its parent's drive woken (mChildDone).
CallDone ==
    /\ c.status = "running" /\ c.inflight
    /\ c' = [c EXCEPT !.status = "done", !.inflight = FALSE]
    /\ w' = IF w.status = "running" THEN [w EXCEPT !.drive = Woken(w.drive)] ELSE w
    /\ op' = <<"call-done">>
    /\ UNCHANGED <<startW, startC, lastGen, drv, subs, nextR, env, changes, verdicts, effects>>

Restart ==
    /\ ~env.restarted
    /\ env' = [env EXCEPT !.restarted = TRUE]
    /\ w' = IF w.status = "running" THEN [w EXCEPT !.drive = "ready"] ELSE w
    /\ c' = IF c.status = "running" THEN [c EXCEPT !.unreached = TRUE, !.inflight = FALSE] ELSE c
    /\ drv' = [g \in Gens |-> NoDrv]
    \* a drive's submission in progress ends with its process
    /\ subs' = [x \in Ids |-> IF subs[x].by # 0 /\ subs[x].st \in {"submitted", "matched"}
                              THEN [subs[x] EXCEPT !.st = "lost"] ELSE subs[x]]
    /\ op' = <<"restart">>
    /\ UNCHANGED <<startW, startC, lastGen, nextR, changes, verdicts, effects>>

\* Run 1 and its tree are cancelled (ADR 0062).
Cancel ==
    /\ ~env.cancelled /\ w.gen = 1 /\ w.status = "running"
    /\ env' = [env EXCEPT !.cancelled = TRUE]
    /\ w' = [w EXCEPT !.status = "cancelled", !.drive = "none"]
    /\ c' = IF c.status = "running" THEN [c EXCEPT !.status = "cancelled", !.inflight = FALSE, !.unreached = FALSE] ELSE c
    /\ op' = <<"cancel">>
    /\ UNCHANGED <<startW, startC, lastGen, drv, subs, nextR, changes, verdicts, effects>>

\* The finished tree is removed (ADR 0054).
Remove ==
    /\ w.gen # 0 /\ w.status \in {"done", "cancelled"}
    /\ w' = NoW
    /\ c' = IF c.cg = w.gen THEN NoC ELSE c
    /\ op' = <<"remove">>
    /\ UNCHANGED <<startW, startC, lastGen, drv, subs, nextR, env, changes, verdicts, effects>>

Next ==
    \/ \E x \in Outside, i \in OutsideInputs : SubmitOut(x, i)
    \/ \E x \in Ids : Check(x) \/ WakeOp(x)
    \/ \E g \in Gens : Claim(g) \/ Park(g) \/ Reach(g) \/ After(g) \/ Stop(g)
    \/ CallDone \/ Restart \/ Cancel \/ Remove

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ Rule \in {"A", "B", "Bp", "C", "N"}
    /\ w.gen \in 0..2 /\ c.cg \in 0..2 /\ lastGen \in 1..2 /\ nextR \in 3..5
    /\ w.drive \in {"none", "ready", "parked", "claimed", "claimed+"}

\* ---- the invariants: facts judged against the truth ----

Refused(x) == \E v \in verdicts : v.x = x /\ v.out = "refused"
Joined(x) == \E v \in verdicts : v.x = x /\ v.out = "match"

\* A refused submission (from outside, or a replay reaching a call) changed
\* nothing of the run it found, in any of its operations (decision 2).
RefusalLeavesRun == \A ch \in changes : ~Refused(ch.x)

\* A run is changed by a submission only of its start request.
ChangedOnlyByItsRequest == \A ch \in changes : subs[ch.x].in = Truth(subs[ch.x].t, ch.g)

\* C's action goes out only when made by its parent's drive, or set off by
\* a submission of its request that was not refused (ADR 0062, 0099).
CallGoesOnOnlyWhenReached ==
    \A e \in effects : e.by # 0 => (subs[e.by].in = startC[e.g] /\ ~Refused(e.by))

\* A submission changes the generation it found; a join is decided by it.
GenerationsApart ==
    /\ \A ch \in changes : ch.g = subs[ch.x].seen
    /\ \A v \in verdicts : v.out = "match" => v.checked = v.seen

\* The verdicts themselves: a match is of the truth; a refusal is of another
\* request, or of another generation than the one found.
VerdictsTrue ==
    /\ \A v \in verdicts : v.out = "match" => subs[v.x].in = Truth(subs[v.x].t, v.seen)
    /\ \A v \in verdicts : v.out = "refused" =>
          (v.checked # v.seen \/ subs[v.x].in # Truth(subs[v.x].t, v.seen))

Safety == RefusalLeavesRun /\ ChangedOnlyByItsRequest /\ CallGoesOnOnlyWhenReached
          /\ GenerationsApart /\ VerdictsTrue

\* ---- the witnesses: violated once the wanted behaviour happened ----

\* A parked W, woken by a joined resubmission of its request, completed.
NotWokenAndCompleted ==
    ~(\E ch \in changes : ch.kind = "unpark" /\ subs[ch.x].t = "W" /\ Joined(ch.x)
                          /\ w.gen = ch.g /\ w.status = "done")

\* After a restart, C, unreached, was reached by its parent's replay of its
\* request, went on, and W completed with its result.
NotReachedAndCompleted ==
    ~(\E ch \in changes : ch.kind = "reach" /\ Joined(ch.x)
                          /\ c.cg = ch.g /\ c.status = "done" /\ w.gen = ch.g /\ w.status = "done")
=============================================================================
