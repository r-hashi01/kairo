--------------------------- MODULE SdkResubmitReach ---------------------------
(* Which submissions of a child's id may make kairod reach it (ADR 0062,
   0065, 0067), once kairod checks a submission's request against the start
   information in the submit itself and wakes only on a match (rule C of
   SdkResubmitWake, ADR 0099 decision 2).

   A child (a call or a child workflow, here a child workflow C) has a
   parent. After kairod restarts, a running child is unreached: it does not
   go on (its work in flight is not issued again) until a submission of its
   id reaches it (EvRecover). Which submissions are a reach:
     - a child made by its parent's replay: the replay of that parent run
       (ADR 0062, ADR 0067 decision 5);
     - a child attached from outside with a parent (external_parent in its
       start record, ADR 0065): a submission from outside with that parent
       (ADR 0065 decision 4, ADR 0067 decision 5); never the parent's
       replay alone.
   Today kairod compares the parent's id only, and only when the submission
   names one (engine/shard.go startRun): a submission without a parent, or
   one from a drive of an earlier run of the parent's id, reaches the child
   too.

   The rule, as constants:
     ParentCheck  how a submission's parent is compared with the child's:
                  "none" today: a named parent by id, an omitted one passes;
                  "id"   a named parent by id; an omitted one does not reach;
                  "gen"  a named parent by id and generation (the parent
                         run's generation kairod recorded when it attached
                         the child); an omitted one does not reach.
     MakeChecksGen  making a child (attach) requires the parent run there
                  to be of the submission's parent generation; FALSE, any
                  unfinished run of the parent's id (today).
     ByOrigin     a child made by a replay is reached only by a submission
                  without the external mark, one attached from outside only
                  by one with it (the mark is in the request's start record,
                  as the SDKs send it, and in the child's record).
     OmittedReachesExternal  a submission without a parent reaches a child
                  attached from outside (one reading of ADR 0065 decision 2:
                  "an omitted parent is the saved one").
     ReturnChecksGen  a result is taken, or given back, only of the
                  generation the submission made or joined (decision 5);
                  FALSE to show the invariant finds it.

   The upgrade (ADR 0103): kairod is updated while SDKs that do not send
   the parent's generation still run, and children made before it have no
   parent generation recorded. Their generation is not guessed.
     OldGens      the generations of W whose drives are run by an old SDK:
                  a submission naming the parent sends no generation;
     OldOutside   the outside submitters of C's id are old SDKs: likewise;
     Genless      how kairod takes a submission naming a parent without its
                  generation: "id" by the parent's id (today), "refuse"
                  refused, changing nothing;
     LegacyChild  C was made before the update: W is in its second run (the
                  first removed), C was made under it with no parent
                  generation recorded, and a drive of the first run goes on
                  (its process has not noticed);
     Legacy       how kairod takes a named parent for a child with no
                  parent generation recorded: "current" a generation sent
                  is compared with the parent's run there now (the
                  submitter drives that run), none sent by the parent's id;
                  "id" by the parent's id even when a generation is sent;
                  "noreach" joined but never reached.

   As in SdkRunIdentity and SdkResubmitWake, what happened is recorded as
   facts (changes, verdicts, effects, children made, results returned and
   taken), and the invariants judge them against the truth: each run's
   start request, which process made each child, and the generation of the
   parent it was made for. kairod's records (the child's external mark and
   recorded parent generation) are what the rules read.

   W (id "w") makes child C (id "c") with request "a" and completes with
   its result. Run 1 of W (request "x") is running; its drive is ready or
   parked; C is none, running or done. Around it:
     submit-w       an outside submitter sends W's id (request "x" or "y");
     submit-e       two outside submitters send C's id, with the parent
                    named (the external Parent option, its generation read
                    then) or omitted, and request "a" or "b": with no C
                    there, a named one attaches C from outside;
     claim, park, reach, after, stop
                    drives of W, one per generation. A drive goes on after
                    kairod restarts or its run ends (a process-local drive
                    that has not noticed yet): it may reach C then, an
                    earlier run's drive reaching a later run's child;
     call-done      C's work returns: C done, its parent woken;
     restart        kairod restarts (once): leases lost, W ready again, C
                    unreached; the SDK processes go on;
     cancel, remove, new-gen
                    run 1 and its tree end and are removed; another makes
                    run 2 of W (request "x"). *)
EXTENDS Naturals, FiniteSets

CONSTANTS ParentCheck, MakeChecksGen, ByOrigin, OmittedReachesExternal, ReturnChecksGen, WInputs, EInputs,
          OldGens, OldOutside, Genless, LegacyChild, Legacy

Gens == {1, 2}
Ks == {1, 2}              \* generations of C's id
SW == 1                   \* the outside submitter of W's id
SE == {2, 3}              \* the outside submitters of C's id
ReachIds == {4, 5}        \* submissions of C's id by drives of W
Ids == {SW} \cup SE \cup ReachIds
ChildIn == "a"

NoW == [gen |-> 0, status |-> "none", sin |-> "none", drive |-> "none"]
NoC == [k |-> 0, status |-> "none", sin |-> "none", ext |-> FALSE, pg |-> 0,
        unreached |-> FALSE, inflight |-> FALSE]
\* pgen: the parent generation the submission sends (0: none); tgen: the
\* truth, the generation of the parent run it is for.
NoSub == [st |-> "idle", t |-> "none", in |-> "none", par |-> "none", pgen |-> 0, tgen |-> 0,
          ext |-> FALSE, who |-> "none", seen |-> 0]
NoDrv == [pc |-> "none", k |-> 0, lease |-> FALSE]

VARIABLES
    \* kairod's records: W's run; C's run (k: its generation, ext: the
    \* external mark of its start record, pg: the parent generation recorded)
    w, c,
    \* the truth: start requests; which process made each C (origin), and
    \* the generation of the parent it was made for
    startW, startC, originC, madeUnder, lastGen, lastK,
    \* process-local drives; the submissions; once-only steps
    drv, subs, nextR, env,
    \* the facts
    changes, verdicts, effects, made, returns, taken,
    op

vars == <<w, c, startW, startC, originC, madeUnder, lastGen, lastK, drv, subs, nextR, env,
          changes, verdicts, effects, made, returns, taken, op>>

G0 == IF LegacyChild THEN 2 ELSE 1     \* W's run at the start

Init ==
    /\ \E d \in {"ready", "parked"}, cs \in IF LegacyChild THEN {"running", "done"} ELSE {"none", "running", "done"} :
          /\ w = [gen |-> G0, status |-> "running", sin |-> "x", drive |-> d]
          /\ c = IF cs = "none" THEN NoC
                 ELSE [k |-> 1, status |-> cs, sin |-> ChildIn, ext |-> FALSE,
                       pg |-> IF LegacyChild THEN 0 ELSE 1,
                       unreached |-> FALSE, inflight |-> cs = "running"]
          /\ lastK = IF cs = "none" THEN 0 ELSE 1
          /\ startC = [k \in Ks |-> IF k = 1 /\ cs # "none" THEN ChildIn ELSE "none"]
          /\ originC = [k \in Ks |-> IF k = 1 /\ cs # "none" THEN "replay" ELSE "none"]
          /\ madeUnder = [k \in Ks |-> IF k = 1 /\ cs # "none" THEN G0 ELSE 0]
          /\ op = <<"init", d, cs>>
    /\ startW = [g \in Gens |-> IF g <= G0 THEN "x" ELSE "none"]
    /\ lastGen = G0
    /\ drv = [g \in Gens |-> IF LegacyChild /\ g = 1 THEN [pc |-> "begin", k |-> 0, lease |-> FALSE] ELSE NoDrv]
    /\ subs = [x \in Ids |-> NoSub]
    /\ nextR = 4
    /\ env = [restarted |-> FALSE, cancelled |-> FALSE]
    /\ changes = {} /\ verdicts = {} /\ effects = {} /\ made = {} /\ returns = {} /\ taken = {}

Live(g) == w.gen = g /\ w.status = "running"
Woken(d) == CASE d = "parked" -> "ready" [] d = "claimed" -> "claimed+" [] OTHER -> d
Released(d) == IF d = "claimed+" THEN "ready" ELSE "parked"
Truth(t, n) == IF n = 0 THEN "none" ELSE IF t = "W" THEN startW[n] ELSE startC[n]

\* ---- kairod ----

\* W's drive made claimable (driveReady).
WakeW(x) ==
    LET d == Woken(w.drive) IN
    /\ w' = [w EXCEPT !.drive = d]
    /\ changes' = IF d # w.drive
                  THEN changes \cup {[x |-> x, t |-> "W", n |-> w.gen,
                                      kind |-> IF w.drive = "parked" THEN "unpark" ELSE "pend"]}
                  ELSE changes

\* An unreached C reached (EvRecover): its work goes out again.
ReachC(x) ==
    IF c.unreached /\ c.status = "running"
    THEN /\ c' = [c EXCEPT !.unreached = FALSE, !.inflight = TRUE]
         /\ changes' = changes \cup {[x |-> x, t |-> "C", n |-> c.k, kind |-> "reach"]}
         /\ effects' = effects \cup {[k |-> c.k, by |-> x]}
    ELSE UNCHANGED <<c, changes, effects>>

\* Submission x of C's id, request q, found C: checked in the submit (rule
\* C); a match joins, and reaches C if the rule lets this submission.
ChildFound(x, q) ==
    LET named == q.par = "w"
        match == c.sin = q.in
        \* No generation recorded (made before the update): one sent is
        \* compared with the parent's run there now; none sent (an old SDK):
        \* by the parent's id, as today, or not at all.
        genOK == CASE ParentCheck # "gen" -> TRUE
                   [] c.pg = 0 /\ Legacy = "current" -> q.pgen = 0 \/ q.pgen = w.gen
                   [] c.pg = 0 -> TRUE
                   [] q.pgen = 0 -> TRUE
                   [] OTHER -> q.pgen = c.pg
        nogen == ParentCheck = "gen" /\ named /\ q.pgen = 0 /\ Genless = "refuse"
        legacyOK == ~(ParentCheck = "gen" /\ c.pg = 0 /\ Legacy = "noreach")
        originOK == ~ByOrigin \/ c.ext = q.ext
        reach == IF named THEN genOK /\ originOK /\ legacyOK
                 ELSE ParentCheck = "none" \/ (OmittedReachesExternal /\ c.ext)
        out == CASE ~match -> "request" [] nogen -> "nogen"
                 [] named /\ ~genOK -> "parent" [] OTHER -> "match"
    IN /\ subs' = [subs EXCEPT ![x] = [q EXCEPT !.st = IF out = "match" THEN "joined" ELSE "refused",
                                                !.seen = c.k]]
       /\ verdicts' = verdicts \cup {[x |-> x, out |-> out, k |-> c.k, live |-> FALSE]}
       /\ IF out = "match" /\ reach THEN ReachC(x) ELSE UNCHANGED <<c, changes, effects>>
       /\ UNCHANGED <<lastK, startC, originC, madeUnder, made>>

\* Submission x of C's id, request q, no C there: attached to the parent
\* run there (engine.go attach), or refused.
ChildMake(x, q) ==
    LET nogen == MakeChecksGen /\ q.pgen = 0 /\ Genless = "refuse"
        ok == w.status = "running" /\ ~nogen /\ (~MakeChecksGen \/ q.pgen = 0 \/ w.gen = q.pgen)
        k == lastK + 1
    IN /\ lastK < 2
       /\ IF ok
          THEN /\ c' = [k |-> k, status |-> "running", sin |-> q.in, ext |-> q.ext, pg |-> w.gen,
                        unreached |-> FALSE, inflight |-> TRUE]
               /\ lastK' = k
               /\ startC' = [startC EXCEPT ![k] = q.in]
               /\ originC' = [originC EXCEPT ![k] = IF q.who = "drive" THEN "replay" ELSE "external"]
               /\ madeUnder' = [madeUnder EXCEPT ![k] = q.tgen]
               /\ made' = made \cup {[k |-> k, meant |-> q.tgen, under |-> w.gen, sent |-> q.pgen # 0]}
               /\ effects' = effects \cup {[k |-> k, by |-> 0]}
               /\ subs' = [subs EXCEPT ![x] = [q EXCEPT !.st = "created", !.seen = k]]
               /\ UNCHANGED <<verdicts, changes>>
          ELSE /\ subs' = [subs EXCEPT ![x] = [q EXCEPT !.st = "refused"]]
               /\ verdicts' = verdicts \cup {[x |-> x, out |-> IF nogen /\ w.status = "running" THEN "nogen" ELSE "parent",
                                              k |-> 0, live |-> Live(q.tgen)]}
               /\ UNCHANGED <<c, lastK, startC, originC, madeUnder, made, effects, changes>>

\* ---- submitters ----

SubmitW(i) ==
    /\ subs[SW].st = "idle" /\ w.gen # 0
    /\ LET match == w.sin = i
           sb == [NoSub EXCEPT !.st = IF match THEN "joined" ELSE "refused", !.t = "W", !.in = i,
                               !.who = "out", !.seen = w.gen]
       IN /\ subs' = [subs EXCEPT ![SW] = sb]
          /\ verdicts' = verdicts \cup {[x |-> SW, out |-> IF match THEN "match" ELSE "request", k |-> w.gen, live |-> FALSE]}
          /\ IF match THEN WakeW(SW) ELSE UNCHANGED <<w, changes>>
    /\ op' = <<"submit-w", i>>
    /\ UNCHANGED <<c, startW, startC, originC, madeUnder, lastGen, lastK, drv, nextR, env,
                   effects, made, returns, taken>>

SubmitE(x, mode, i) ==
    /\ subs[x].st = "idle"
    /\ x = 3 => subs[2].st # "idle"
    /\ LET named == mode = "named"
           q == [NoSub EXCEPT !.t = "C", !.in = i, !.par = IF named THEN "w" ELSE "none",
                              !.pgen = IF named /\ ~OldOutside THEN w.gen ELSE 0,
                              !.tgen = IF named THEN w.gen ELSE 0, !.ext = named, !.who = "out"]
       IN IF c.status = "none"
          THEN named /\ ChildMake(x, q)
          ELSE ChildFound(x, q)
    /\ op' = <<"submit-e", x, mode, i>>
    /\ UNCHANGED <<w, startW, lastGen, drv, nextR, env, returns, taken>>

\* A submitter that made or joined a run is given its result once it has
\* finished; another generation there: an error (ReturnChecksGen).
Return(x) ==
    /\ subs[x].st \in {"joined", "created"}
    /\ LET sb == subs[x]
           cur == IF sb.t = "W" THEN w.gen ELSE c.k
           fin == IF sb.t = "W" THEN w.status \in {"done", "cancelled"} ELSE c.status \in {"done", "cancelled"}
       IN IF ReturnChecksGen /\ cur # sb.seen
          THEN /\ subs' = [subs EXCEPT ![x].st = "lost"]
               /\ UNCHANGED returns
          ELSE /\ fin
               /\ subs' = [subs EXCEPT ![x].st = "returned"]
               /\ returns' = returns \cup {[x |-> x, of |-> sb.seen, from |-> cur]}
    /\ op' = <<"return", x>>
    /\ UNCHANGED <<w, c, startW, startC, originC, madeUnder, lastGen, lastK, drv, nextR, env,
                   changes, verdicts, effects, made, taken>>

\* ---- drives of W ----

Claim(g) ==
    /\ Live(g) /\ w.drive = "ready" /\ drv[g].pc = "none"
    /\ w' = [w EXCEPT !.drive = "claimed"]
    /\ drv' = [drv EXCEPT ![g] = [pc |-> "begin", k |-> 0, lease |-> TRUE]]
    /\ op' = <<"claim", g>>
    /\ UNCHANGED <<c, startW, startC, originC, madeUnder, lastGen, lastK, subs, nextR, env,
                   changes, verdicts, effects, made, returns, taken>>

\* The lease handed back without retry; a lease lost does nothing.
Release(g) ==
    /\ w' = IF Live(g) /\ drv[g].lease THEN [w EXCEPT !.drive = Released(w.drive)] ELSE w
    /\ drv' = [drv EXCEPT ![g] = NoDrv]

Park(g) ==
    /\ drv[g].pc = "begin"
    /\ Release(g)
    /\ op' = <<"park", g>>
    /\ UNCHANGED <<c, startW, startC, originC, madeUnder, lastGen, lastK, subs, nextR, env,
                   changes, verdicts, effects, made, returns, taken>>

\* The replay of W's generation g reaches C (whether its run is still
\* there or not: the process has not noticed).
Reach(g) ==
    /\ drv[g].pc = "begin" /\ nextR \in ReachIds
    /\ LET x == nextR
           q == [NoSub EXCEPT !.t = "C", !.in = ChildIn, !.par = "w", !.pgen = IF g \in OldGens THEN 0 ELSE g,
                              !.tgen = g, !.ext = FALSE, !.who = "drive"]
       IN /\ IF c.status = "none" THEN ChildMake(x, q) ELSE ChildFound(x, q)
          /\ drv' = [drv EXCEPT ![g].pc = IF subs'[x].st \in {"joined", "created"} THEN "at" ELSE "stop",
                                ![g].k = subs'[x].seen]
    /\ nextR' = nextR + 1
    /\ op' = <<"reach", g>>
    /\ UNCHANGED <<w, startW, lastGen, env, returns, taken>>

\* C made or joined: W completes with C's result if it is done (of the
\* generation made or joined), else the lease goes back to wait for C.
After(g) ==
    /\ drv[g].pc = "at"
    /\ IF Live(g) /\ drv[g].lease /\ c.status = "done" /\ (~ReturnChecksGen \/ c.k = drv[g].k)
       THEN /\ w' = [w EXCEPT !.status = "done", !.drive = "none"]
            /\ drv' = [drv EXCEPT ![g] = NoDrv]
            /\ taken' = taken \cup {[g |-> g, of |-> drv[g].k, from |-> c.k]}
       ELSE /\ Release(g)
            /\ UNCHANGED taken
    /\ op' = <<"after", g>>
    /\ UNCHANGED <<c, startW, startC, originC, madeUnder, lastGen, lastK, subs, nextR, env,
                   changes, verdicts, effects, made, returns>>

Stop(g) ==
    /\ drv[g].pc = "stop"
    /\ Release(g)
    /\ op' = <<"stop", g>>
    /\ UNCHANGED <<c, startW, startC, originC, madeUnder, lastGen, lastK, subs, nextR, env,
                   changes, verdicts, effects, made, returns, taken>>

\* ---- the environment ----

CallDone ==
    /\ c.status = "running" /\ c.inflight
    /\ c' = [c EXCEPT !.status = "done", !.inflight = FALSE]
    /\ w' = IF w.status = "running" THEN [w EXCEPT !.drive = Woken(w.drive)] ELSE w
    /\ op' = <<"call-done">>
    /\ UNCHANGED <<startW, startC, originC, madeUnder, lastGen, lastK, drv, subs, nextR, env,
                   changes, verdicts, effects, made, returns, taken>>

Restart ==
    /\ ~env.restarted
    /\ env' = [env EXCEPT !.restarted = TRUE]
    /\ w' = IF w.status = "running" THEN [w EXCEPT !.drive = "ready"] ELSE w
    /\ c' = IF c.status = "running" THEN [c EXCEPT !.unreached = TRUE, !.inflight = FALSE] ELSE c
    /\ drv' = [g \in Gens |-> [drv[g] EXCEPT !.lease = FALSE]]
    /\ op' = <<"restart">>
    /\ UNCHANGED <<startW, startC, originC, madeUnder, lastGen, lastK, subs, nextR,
                   changes, verdicts, effects, made, returns, taken>>

Cancel ==
    /\ ~env.cancelled /\ w.gen = 1 /\ w.status = "running"
    /\ env' = [env EXCEPT !.cancelled = TRUE]
    /\ w' = [w EXCEPT !.status = "cancelled", !.drive = "none"]
    /\ c' = IF c.status = "running" THEN [c EXCEPT !.status = "cancelled", !.inflight = FALSE, !.unreached = FALSE] ELSE c
    /\ op' = <<"cancel">>
    /\ UNCHANGED <<startW, startC, originC, madeUnder, lastGen, lastK, drv, subs, nextR,
                   changes, verdicts, effects, made, returns, taken>>

Remove ==
    /\ w.gen # 0 /\ w.status \in {"done", "cancelled"}
    /\ w' = NoW
    /\ c' = NoC
    /\ op' = <<"remove">>
    /\ UNCHANGED <<startW, startC, originC, madeUnder, lastGen, lastK, drv, subs, nextR, env,
                   changes, verdicts, effects, made, returns, taken>>

NewGen ==
    /\ w.gen = 0 /\ lastGen < 2
    /\ w' = [gen |-> 2, status |-> "running", sin |-> "x", drive |-> "ready"]
    /\ startW' = [startW EXCEPT ![2] = "x"]
    /\ lastGen' = 2
    /\ op' = <<"new-gen">>
    /\ UNCHANGED <<c, startC, originC, madeUnder, lastK, drv, subs, nextR, env,
                   changes, verdicts, effects, made, returns, taken>>

Next ==
    \/ \E i \in WInputs : SubmitW(i)
    \/ \E x \in SE, mode \in {"named", "omitted"}, i \in EInputs : SubmitE(x, mode, i)
    \/ \E x \in {SW} \cup SE : Return(x)
    \/ \E g \in Gens : Claim(g) \/ Park(g) \/ Reach(g) \/ After(g) \/ Stop(g)
    \/ CallDone \/ Restart \/ Cancel \/ Remove \/ NewGen

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ ParentCheck \in {"none", "id", "gen"}
    /\ Genless \in {"id", "refuse"} /\ Legacy \in {"current", "id", "noreach"} /\ OldGens \subseteq Gens
    /\ w.gen \in 0..2 /\ c.k \in 0..2 /\ lastK \in 0..2 /\ nextR \in 4..6
    /\ w.drive \in {"none", "ready", "parked", "claimed", "claimed+"}

\* ---- the invariants: facts judged against the truth ----

Refused(x) == \E v \in verdicts : v.x = x /\ v.out # "match"
Joined(x) == \E v \in verdicts : v.x = x /\ v.out = "match"

\* A refused submission changed nothing (ADR 0099, decision 2).
RefusalLeavesRun == \A ch \in changes : ~Refused(ch.x)

\* A run is changed only by a submission of its start request.
ChangedOnlyByItsRequest == \A ch \in changes : subs[ch.x].in = Truth(ch.t, ch.n)

\* A reach of C generation k, by the truth of who sent it: a child made by
\* a replay, by the replay of the parent run it was made for; one attached
\* from outside, by an outside submission naming that parent run. And of
\* its request, not refused.
LegitReach(x, k) ==
    /\ subs[x].in = startC[k] /\ ~Refused(x)
    /\ IF originC[k] = "replay"
       THEN subs[x].who = "drive" /\ subs[x].tgen = madeUnder[k]
       ELSE subs[x].who = "out" /\ subs[x].par = "w" /\ subs[x].tgen = madeUnder[k]

\* An unreached child goes on only when legitimately reached (ADR 0062,
\* 0065, 0067), strictly: a child attached from outside only by a
\* submission naming its parent run.
ChildGoesOnOnlyWhenReached == \A e \in effects : e.by # 0 => LegitReach(e.by, e.k)

\* The rule ADR 0103 adopts, keeping ADR 0065 decision 2: a child attached
\* from outside is legitimately reached also by an outside submission
\* without a parent (the saved parent is its parent); one made by a replay
\* never is.
LegitReach65(x, k) ==
    \/ LegitReach(x, k)
    \/ /\ subs[x].in = startC[k] /\ ~Refused(x)
       /\ originC[k] = "external" /\ subs[x].who = "out" /\ subs[x].par = "none"

ChildGoesOnOnlyWhenReached65 == \A e \in effects : e.by # 0 => LegitReach65(e.by, e.k)

\* The same, within the guarantee's scope across an old SDK: a child not
\* made by a submission without its parent's generation, reached by a
\* submission that sends it or names no parent.
SentGen(x) == subs[x].par = "none" \/ subs[x].pgen # 0
ChildInScope(k) == \A m \in made : m.k = k => m.sent

ChildGoesOnOnlyWhenReached65InScope ==
    \A e \in effects : e.by # 0 /\ SentGen(e.by) /\ ChildInScope(e.k) => LegitReach65(e.by, e.k)

\* A child is attached under the parent run it was made for.
ChildMadeUnderItsParent == \A m \in made : m.meant = m.under

\* The same, for submissions that send the parent's generation.
ChildMadeUnderItsParentInScope == \A m \in made : m.sent => m.meant = m.under

\* A submission changes the generation it found; a result taken or given
\* back is of the generation made or joined.
GenerationsApart ==
    /\ \A ch \in changes : ch.n = subs[ch.x].seen
    /\ \A r \in returns : r.from = r.of
    /\ \A t \in taken : t.from = t.of

\* The verdicts: a match is the truth; a request refused is another
\* request; a parent refused is not the parent run the child was made for
\* (or, making one, not a running parent of that generation).
VerdictsTrue ==
    \A v \in verdicts :
        LET t == subs[v.x].t IN
        /\ v.out = "match" => subs[v.x].in = Truth(t, v.k)
        /\ v.out = "request" => subs[v.x].in # Truth(t, v.k)
        /\ v.out = "parent" => IF v.k = 0 THEN ~v.live ELSE subs[v.x].tgen # madeUnder[v.k]
        /\ v.out = "nogen" => subs[v.x].par = "w" /\ subs[v.x].pgen = 0

\* ---- the witnesses: violated once the wanted behaviour happened ----

\* A parked W, woken by a resubmission of its request, completed.
NotWokenAndCompleted ==
    ~(\E ch \in changes : ch.kind = "unpark" /\ ch.t = "W" /\ Joined(ch.x)
                          /\ w.gen = ch.n /\ w.status = "done")

\* After a restart, the replay reached its unreached child, which went on;
\* W completed with that child's result.
NotReachedAndCompleted ==
    ~(\E ch \in changes : ch.kind = "reach" /\ subs[ch.x].who = "drive" /\ originC[ch.n] = "replay"
                          /\ c.k = ch.n /\ c.status = "done" /\ w.status = "done"
                          /\ \E t \in taken : t.of = ch.n)

\* After a restart, a child attached from outside was reached by an outside
\* resubmission naming its parent, went on, and its result was given back.
NotExternalReachedAndCompleted ==
    ~(\E ch \in changes : ch.kind = "reach" /\ subs[ch.x].who = "out" /\ subs[ch.x].par = "w"
                          /\ originC[ch.n] = "external" /\ c.k = ch.n /\ c.status = "done"
                          /\ \E r \in returns : r.x = ch.x /\ r.of = ch.n)

\* An old SDK's drive (sending no parent generation) reached its unreached
\* child after a restart, which went on; W completed with its result.
NotOldReachedAndCompleted ==
    ~(\E ch \in changes : ch.kind = "reach" /\ subs[ch.x].who = "drive" /\ subs[ch.x].pgen = 0
                          /\ c.k = ch.n /\ c.status = "done" /\ w.status = "done"
                          /\ \E t \in taken : t.of = ch.n)

\* ADR 0065 decision 2, "an omitted parent is the saved one": a child
\* attached from outside reached by a resubmission without a parent.
NotOmittedReachedExternal ==
    ~(\E ch \in changes : ch.kind = "reach" /\ subs[ch.x].par = "none"
                          /\ originC[ch.n] = "external" /\ c.k = ch.n /\ c.status = "done")
=============================================================================
