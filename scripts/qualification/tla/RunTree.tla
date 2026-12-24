------------------------------- MODULE RunTree -------------------------------
(* kairod's run tree (docs/verification-model.ja.md, stage 1): a parent
   workflow P (id "p") and a run of id "c" that may be its child (a call or a
   child workflow) or a run of its own, around what kairod keeps for them:
   the children index of P, the finished runs' markers (expiring, then
   swept), P's drive, a lane that can stop, and recovery after a restart in
   either order of the two shards.

   This is a verification model of kairod's implementation: the index, the
   markers and the order of cleanup are its own. What it must keep is
   judged with KairoDomain's properties on facts, against the truth: what
   was started, for which request, under which parent run, kept in
   variables of its own (tRun, shadow), never read off the implementation's state.

   Each rule kairod follows now is a constant; FALSE brings back the rule
   that one of the faults found in the ADR 0103 reviews had (section 10 of
   the document):
     LaneChecks      1  a submission while c's lane is stopped is checked
                        against the run it finds, its request too
     ByRecordedGen   2  a finished child is answered by the parent run it
                        recorded, not the parent's run now
     MarkerKind      3  a finished graph child's marker records that it is
                        a graph run (ADR 0104): not taken for an SDK record
                        made before digests
     RecoverKeeps    4  recovering the parent does not forget the children
                        recovered before it (#246)
     IndexByGen      5  the parent's children and its finish's wait are of
                        the parent's run now
     DetachByGen     7  a removal from the index is of the parent run the
                        child was attached to
     WakeByGen       8  a child's finish wakes the parent only if of its
                        run now
     KeepSameRun     9  a new run of c in the same parent run keeps the
                        place, not removed with the earlier one's cleanup
     RetakeFinished 10  an attach takes a place an earlier run left
                        finished
     RestorePlace   11  a submission answered from a child finished
                        meanwhile gives its place back finished
     PlaceQuiet     13  giving that place back does not wake the parent
     MarkerParent   15  ... only if the finished run is of the parent named
     RecoverKind    3'  recovery keeps a graph child's marker's record that
                        it is a graph run (judged the same after a restart)
   (Faults 6, 12 and 14 are the SDKs', in SdkResult.)
   And kairod's rules of ADR 0105 (a workflow past its retention):
     ClaimsByAge        P's drive is not handed once P is past its
                        retention (decision 2): its driver takes none
     CallsByAge         a submission naming P that would make a new run of
                        c is refused once P is past its retention, judged
                        as the run would be made (decision 3)
   The truth does not use them: P is past its retention once the time
   passed after it started (elapse while it runs, a fact of the time). The
   retention is one, fixed (ADR 0105's premise), and every run here keeps
   markers. With these rules, a run of c is not made again under P's run
   once c's marker expired (faults 9 and 10's scenes by the retention):
   those are checked by the engine's tests (docs/verification-model.ja.md).

   Operations. Environment: submit (a submission of c's id, with P named
   at its run now or no parent, request "a" or "b", an SDK call or a graph
   run), finish-c (c's work returns), finish-p (P's guarded finish),
   cancel-p (P's run ends without its children), elapse (the retention
   ends for every finished run), sweep-c (c's expired marker is swept,
   when another run finishes on its shard), new-p (another run of P, once
   its marker expired), park (P's drive parks), restart (once), stop-lane
   (once, while c runs; c on its own shard), judge (an SDK submission of
   c's id naming P, answered by c's finished run's marker at its look:
   once before a restart and once after, so that the same record is judged
   for the same request on both sides of it). kairod: rest (a submission,
   having looked for a finished run of its id, attaches to its parent and
   starts). A submission is held only where kairod has a point to hold it
   (testBeforeAttach): between its look and the rest. *)
EXTENDS KairoDomain, Naturals, FiniteSets

CONSTANTS LaneChecks, ByRecordedGen, MarkerKind, RecoverKeeps, IndexByGen, DetachByGen,
          WakeByGen, KeepSameRun, RetakeFinished, RestorePlace, PlaceQuiet, MarkerParent, RecoverKind,
          CallsByAge, ClaimsByAge,
          Judges   \* the configuration of judgments across a restart: judge on, the
                   \* operations it does not need (lane, sweep, P's next run, cancel,
                   \* park, runs of their own, the time passing) off

Subs == {1, 2}
MaxP == 2
MaxC == 2

NoRun == [gen |-> 0]
NoRef == [pgen |-> 0, done |-> FALSE, none |-> TRUE]
Ref(g) == [pgen |-> g, done |-> FALSE, none |-> FALSE]
Idle == [pc |-> "idle"]

VARIABLES
    \* kairod: P's run and its marker's expiry, P's drive; c's running run,
    \* c's marker; P's index entry for c; c's lane; the recovery order
    p, pexp, drive, live, mark, idx, lane, parentFirst,
    \* the submissions
    subs,
    \* the truth: c's run as it truly is (its start and state), P's drive
    \* had no refused operation acted (the shadow), counters, once-only steps
    tRun, shadow, lastP, lastC, env,
    \* the facts
    acts, responses, cleanups, verdicts,
    op

vars == <<p, pexp, drive, live, mark, idx, lane, parentFirst, subs, tRun, shadow, lastP, lastC, env,
          acts, responses, cleanups, verdicts, op>>

PRun == Run("p", p.gen)

Init ==
    /\ p = [gen |-> 1, st |-> "running"]
    /\ pexp = FALSE
    /\ drive = "ready" /\ shadow = "ready"
    /\ live = NoRun /\ mark = NoRun /\ idx = NoRef /\ lane = FALSE
    /\ parentFirst \in BOOLEAN
    /\ subs = [s \in Subs |-> Idle]
    /\ tRun = NoRun
    /\ lastP = 1 /\ lastC = 0 /\ env = {}
    /\ acts = {} /\ responses = {} /\ cleanups = {} /\ verdicts = {}
    /\ op = <<"init", parentFirst>>

----------------------------------------------------------------------------
(* The truth. *)

\* c's run that is there (running, or finished and kept).
TFound == tRun # NoRun /\ ~(tRun.st = "finished" /\ tRun.exp)

\* P's run now started before the retention passed (set by elapse while it
\* runs; a next run of P starts within it).
Old == "p-old" \in env

\* What the truth allows as the answer to submission q. The parent run it
\* names gone (ended, or another run of P there): the submission is refused,
\* except that a child finished and kept may be answered by its record
\* (when found by the look, before any attach).
FoundAllowed(q) ==
    IF tRun.parent # q.parent THEN {Answer("refused", "parent")}
    ELSE IF tRun.pgen # q.pgen THEN {Answer("refused", "parent")}
    \* an SDK run and a graph run's request cannot be checked against each other
    ELSE IF q.kind # tRun.kind THEN {Answer("refused", "unverifiable")}
    ELSE IF q.kind = "sdk" /\ tRun.req # q.req THEN {Answer("refused", "request")}
    ELSE {Answer("ok", "existing")}

SubAllowed(q) ==
    LET gone == q.parent = "p" /\ ~(p.st = "running" /\ p.gen = q.pgen)
    IN IF ~TFound THEN
           IF lane THEN {Answer("error", "lane")}
           ELSE IF gone THEN {Answer("refused", "parent")}
           \* made for P past its retention: it may be a call P made before,
           \* its record gone (ADR 0105)
           ELSE IF q.parent = "p" /\ Old THEN {Answer("refused", "expired")}
           ELSE {Answer("ok", "made")}
       ELSE IF gone /\ tRun.st = "running" THEN {Answer("refused", "parent")}
       ELSE FoundAllowed(q) \cup (IF gone THEN {Answer("refused", "parent")} ELSE {})

\* What the truth allows as the answer to P's finish: refused while a child
\* of P's run now is unfinished.
FinishAllowed ==
    IF tRun # NoRun /\ tRun.st = "running" /\ tRun.parent = "p" /\ tRun.pgen = p.gen
    THEN {Answer("refused", "unsettled")}
    ELSE {Answer("ok", "")}

\* The truth of a submission that makes c: a new run of c, under P's run
\* named.
Made(q) == [gen |-> lastC + 1, kind |-> q.kind, parent |-> q.parent,
            pgen |-> IF q.parent = "p" THEN q.pgen ELSE 0, req |-> q.req, st |-> "running", exp |-> FALSE]

----------------------------------------------------------------------------
(* kairod's index. *)

\* Removing c from P's index, as a removal of the parent run of generation g.
Detach(i, g) == IF ~i.none /\ (~DetachByGen \/ i.pgen = g) THEN NoRef ELSE i

\* Whether P's index shows c, for P's run now.
Shows(i) == ~i.none /\ (~IndexByGen \/ i.pgen = p.gen)

\* A marker as kairod writes it when c finishes.
MarkOf(r) == [gen |-> r.gen, kind |-> r.kind, graph |-> MarkerKind /\ r.kind = "graph",
              parent |-> r.parent, pgen |-> r.pgen, req |-> r.req, exp |-> FALSE]

\* kairod's answer from c's finished run m (answerFinished, checkFinishedRun).
\* legacy: a marker without a digest that is not marked as a graph run.
FinishedAnswer(q, m) ==
    LET legacy == m.kind = "graph" /\ ~m.graph
        want == IF ByRecordedGen THEN m.pgen ELSE p.gen
    IN IF q.parent # "" /\ q.parent # m.parent THEN Answer("refused", "parent")
       ELSE IF q.parent # "" /\ q.pgen # want THEN Answer("refused", "parent")
       ELSE IF q.kind = "sdk" /\ legacy THEN
            (IF q.parent # "" THEN Answer("ok", "existing") ELSE Answer("refused", "unverifiable"))
       ELSE IF q.kind # m.kind THEN Answer("refused", "unverifiable")
       ELSE IF q.kind = "sdk" /\ m.req # q.req THEN Answer("refused", "request")
       ELSE Answer("ok", "existing")

\* kairod's answer from c's running run r (startRun's duplicate, answerExisting).
LiveAnswer(q, r) ==
    IF q.parent # "" /\ q.parent # r.parent THEN Answer("refused", "parent")
    ELSE IF q.parent # "" /\ q.pgen # r.pgen THEN Answer("refused", "parent")
    ELSE IF q.kind # r.kind THEN Answer("refused", "unverifiable")
    ELSE IF q.kind = "sdk" /\ r.req # q.req THEN Answer("refused", "request")
    ELSE Answer("ok", "existing")

Cond(q) == [req |-> q.req, parent |-> q.parent, pgen |-> q.pgen, kind |-> q.kind]

Respond(q, a) == responses' = responses \cup
    {[op |-> "submit", kind |-> a.kind, reason |-> a.reason, allowed |-> SubAllowed(q)]}

Judged(q, gen, a) == verdicts' = verdicts \cup
    {[record |-> Run("c", gen), cond |-> Cond(q), verdict |-> a, restarted |-> "restart" \in env]}

\* A new run of c, for submission q (attached under P's run ag, the index
\* then i1); an expired marker of an earlier run of c is forgotten.
MakeC(q, ag, i1) ==
    LET r == [gen |-> lastC + 1, kind |-> q.kind, parent |-> q.parent,
              pgen |-> IF q.parent = "p" THEN ag ELSE 0, req |-> q.req]
        forget == mark # NoRun /\ mark.parent = "p" /\
                  ~(KeepSameRun /\ r.parent = "p" /\ mark.pgen = r.pgen)
        i2 == IF forget THEN Detach(i1, mark.pgen) ELSE i1
    IN /\ Respond(q, Answer("ok", "made"))
       /\ live' = r
       /\ mark' = NoRun
       /\ idx' = i2
       /\ lastC' = lastC + 1
       /\ tRun' = Made(q)
       /\ cleanups' = IF mark = NoRun THEN cleanups ELSE cleanups \cup
            {[expired |-> Run("c", mark.gen),
              changed |-> {Run("c", mark.gen)} \cup
                          (IF r.parent = "p" /\ ~i1.none /\ i2.none THEN {Run("c", r.gen)} ELSE {})]}
       /\ UNCHANGED <<p, pexp, drive, lane, parentFirst, shadow, lastP, env, acts, verdicts>>

----------------------------------------------------------------------------
(* Environment. *)

\* A submission of c's id naming P: it looks for a finished run of its id (a
\* marker not expired) and is answered by it, or goes on to the rest, held
\* between the two only where kairod has a point to hold it. A graph run
\* only makes c.
Submit(s, par, req, kind) ==
    /\ subs[s] = Idle
    /\ par = "p" /\ p.st = "running"
    /\ kind = "graph" => ~TFound
    /\ LET q == [pc |-> "held", parent |-> par, pgen |-> IF par = "p" THEN p.gen ELSE 0, req |-> req, kind |-> kind]
       IN IF mark # NoRun /\ ~mark.exp
          THEN LET a == FinishedAnswer(q, mark)
               IN /\ subs' = [subs EXCEPT ![s] = [q EXCEPT !.pc = "done"]]
                  /\ Respond(q, a)
                  /\ Judged(q, mark.gen, a)
          ELSE /\ subs' = [subs EXCEPT ![s] = q]
               /\ UNCHANGED <<responses, verdicts>>
    /\ op' = <<"submit", s, par, req, kind>>
    /\ UNCHANGED <<p, pexp, drive, live, mark, idx, lane, parentFirst, tRun, shadow, lastP, lastC, env,
                   acts, cleanups>>

\* An SDK submission of c's id naming P's run now, answered at its look by
\* c's finished run's marker: at most once before a restart and once after
\* (it holds no submission slot).
Judge(req, kind) ==
    LET tag == IF "restart" \in env THEN "judge-after" ELSE "judge-before"
        q == [pc |-> "done", parent |-> "p", pgen |-> p.gen, req |-> req, kind |-> kind]
        a == FinishedAnswer(q, mark)
    IN /\ Judges
       /\ tag \notin env
       /\ p.st = "running" /\ mark # NoRun /\ ~mark.exp
       /\ Respond(q, a)
       /\ Judged(q, mark.gen, a)
       /\ env' = env \cup {tag}
       /\ op' = <<"judge", req, kind>>
       /\ UNCHANGED <<p, pexp, drive, live, mark, idx, lane, parentFirst, subs, tRun, shadow, lastP, lastC,
                      acts, cleanups>>

\* A submission of c's id with no parent: only of a new run of c of its own
\* (the reach of a child by a submission omitting its parent, ADR 0065, is
\* not this model's). Made at once, never held.
SubmitRoot(s, req) ==
    /\ subs[s] = Idle
    /\ ~TFound /\ live = NoRun /\ ~(mark # NoRun /\ ~mark.exp) /\ ~lane
    /\ subs' = [subs EXCEPT ![s] = [pc |-> "done"]]
    /\ op' = <<"submit-root", s, req>>
    /\ MakeC([pc |-> "done", parent |-> "", pgen |-> 0, req |-> req, kind |-> "sdk"], 0, idx)

\* c's work returns: c finishes, its marker written; P's index marks its
\* place done, and P is woken.
FinishC ==
    /\ live # NoRun /\ ~lane
    /\ mark' = MarkOf(live)
    /\ live' = NoRun
    /\ idx' = IF idx.none THEN idx ELSE [idx EXCEPT !.done = TRUE]
    /\ LET wake == live.parent = "p" /\ p.st = "running" /\ (~WakeByGen \/ live.pgen = p.gen)
       IN /\ drive' = IF wake /\ drive = "parked" THEN "ready" ELSE drive
          /\ shadow' = IF wake /\ shadow = "parked" THEN "ready" ELSE shadow
          \* a wake is a fact once it shows: P's parked drive made ready
          /\ acts' = IF wake /\ drive = "parked"
                     THEN acts \cup {[op |-> "wake", target |-> Run("p", live.pgen), applied |-> PRun]} ELSE acts
    /\ tRun' = [tRun EXCEPT !.st = "finished"]
    /\ op' = <<"finish-c">>
    /\ UNCHANGED <<p, pexp, lane, parentFirst, subs, lastP, lastC, env, responses, cleanups, verdicts>>

\* P's guarded finish: refused while its index shows an unfinished child.
\* Its drive tries again until it is taken (progress assumes it does).
FinishP ==
    /\ p.st = "running"
    /\ LET refuse == Shows(idx) /\ ~idx.done
           a == IF refuse THEN Answer("refused", "unsettled") ELSE Answer("ok", "")
       IN /\ responses' = responses \cup {[op |-> "finish", kind |-> a.kind, reason |-> a.reason, allowed |-> FinishAllowed]}
          /\ p' = IF refuse THEN p ELSE [p EXCEPT !.st = "ended"]
          /\ drive' = IF refuse THEN drive ELSE "none"
          /\ shadow' = IF refuse THEN shadow ELSE "none"
          \* P running at the restart, finished after it
          /\ env' = IF ~refuse /\ "restart-running" \in env THEN env \cup {"finished-after-restart"} ELSE env
    /\ op' = <<"finish-p">>
    /\ UNCHANGED <<pexp, live, mark, idx, lane, parentFirst, subs, tRun, lastP, lastC, acts, cleanups, verdicts>>

\* P's run ends without its children (an unguarded cancel, a limit).
CancelP ==
    /\ p.st = "running"
    /\ "cancel-p" \notin env
    /\ p' = [p EXCEPT !.st = "ended"]
    /\ drive' = "none" /\ shadow' = "none"
    /\ env' = env \cup {"cancel-p"}
    /\ op' = <<"cancel-p">>
    /\ UNCHANGED <<pexp, live, mark, idx, lane, parentFirst, subs, tRun, lastP, lastC, acts, responses, cleanups, verdicts>>

\* The retention ends for every finished run.
Elapse ==
    /\ (p.st = "ended" /\ ~pexp) \/ (mark # NoRun /\ ~mark.exp)
    /\ "elapse" \notin env \/ "elapse2" \notin env
    /\ pexp' = (pexp \/ p.st = "ended")
    /\ mark' = IF mark = NoRun THEN mark ELSE [mark EXCEPT !.exp = TRUE]
    /\ tRun' = IF tRun # NoRun /\ tRun.st = "finished" THEN [tRun EXCEPT !.exp = TRUE] ELSE tRun
    /\ env' = env \cup {IF "elapse" \in env THEN "elapse2" ELSE "elapse"} \cup (IF p.st = "running" THEN {"p-old"} ELSE {})
    /\ op' = <<"elapse">>
    /\ UNCHANGED <<p, drive, live, idx, lane, parentFirst, subs, shadow, lastP, lastC, acts, responses, cleanups, verdicts>>

\* c's expired marker is swept (another run finishes on its shard): its
\* place among its parent's children goes.
SweepC ==
    /\ mark # NoRun /\ mark.exp /\ ~lane
    /\ LET i2 == IF mark.parent = "p" THEN Detach(idx, mark.pgen) ELSE idx
       IN /\ idx' = i2
          /\ cleanups' = cleanups \cup
                {[expired |-> Run("c", mark.gen),
                  changed |-> {Run("c", mark.gen)} \cup
                              (IF i2 # idx /\ live # NoRun /\ live.parent = "p" THEN {Run("c", live.gen)} ELSE {})]}
    /\ mark' = NoRun
    /\ op' = <<"sweep-c">>
    /\ UNCHANGED <<p, pexp, drive, live, lane, parentFirst, subs, tRun, shadow, lastP, lastC, env,
                   acts, responses, verdicts>>

\* Another run of P, once its marker expired: a new run forgets the earlier
\* run's tree.
NewP ==
    /\ p.st = "ended" /\ pexp /\ lastP < MaxP
    /\ p' = [gen |-> lastP + 1, st |-> "running"]
    /\ lastP' = lastP + 1
    /\ pexp' = FALSE
    /\ idx' = NoRef
    /\ drive' = "ready" /\ shadow' = "ready"
    /\ env' = env \ {"cancel-p", "p-old"}
    /\ op' = <<"new-p">>
    /\ UNCHANGED <<live, mark, lane, parentFirst, subs, tRun, lastC, acts, responses, cleanups, verdicts>>

\* P's drive parks (its driver took it and let it go, waiting).
Park ==
    /\ p.st = "running" /\ drive = "ready"
    /\ ~(ClaimsByAge /\ Old) \* not handed past its retention
    /\ drive' = "parked"
    /\ shadow' = IF shadow = "ready" THEN "parked" ELSE shadow
    /\ op' = <<"park">>
    /\ UNCHANGED <<p, pexp, live, mark, idx, lane, parentFirst, subs, tRun, lastP, lastC, env,
                   acts, responses, cleanups, verdicts>>

\* kairod restarts (once, with no submission held): P's index is recovered
\* from the records, the two shards in the order parentFirst says.
Restart ==
    /\ "restart" \notin env /\ ~lane
    /\ \A s \in Subs : subs[s].pc # "held"
    \* an expired marker is not recovered (recoverMarkers), nor its place
    /\ LET rec == IF live # NoRun /\ live.parent = "p" THEN Ref(live.pgen)
                  ELSE IF mark # NoRun /\ mark.parent = "p" /\ ~mark.exp THEN [Ref(mark.pgen) EXCEPT !.done = TRUE]
                  ELSE NoRef
       IN idx' = IF ~RecoverKeeps /\ ~parentFirst /\ p.st = "running" THEN NoRef ELSE rec
    /\ drive' = IF p.st = "running" THEN "ready" ELSE "none"
    /\ shadow' = IF p.st = "running" THEN "ready" ELSE "none"
    \* the markers recovered from the done log
    /\ mark' = IF mark # NoRun /\ mark.exp THEN NoRun
              ELSE IF ~RecoverKind /\ mark # NoRun THEN [mark EXCEPT !.graph = FALSE] ELSE mark
    /\ env' = env \cup {"restart"} \cup (IF p.st = "running" THEN {"restart-running"} ELSE {})
    /\ op' = <<"restart">>
    /\ UNCHANGED <<p, pexp, live, lane, parentFirst, subs, tRun, lastP, lastC, acts, responses, cleanups, verdicts>>

\* c's lane stops for good (once, while c runs): nothing more of it is
\* recorded.
StopLane ==
    /\ ~lane /\ live # NoRun
    /\ lane' = TRUE
    /\ op' = <<"stop-lane">>
    /\ UNCHANGED <<p, pexp, drive, live, mark, idx, parentFirst, subs, tRun, shadow, lastP, lastC, env,
                   acts, responses, cleanups, verdicts>>

----------------------------------------------------------------------------
(* kairod: the rest of a submission, after its look: it attaches to its
   parent (P's shard), then starts (c's shard). *)

Rest(s) ==
    LET q == subs[s] IN
    /\ q.pc = "held"
    /\ subs' = [subs EXCEPT ![s].pc = "done"]
    /\ op' = <<"rest", s>>
    /\ IF q.parent = "p" /\ ~(p.st = "running" /\ p.gen = q.pgen)
       THEN \* the attach is refused: the parent's run is not there
            /\ Respond(q, Answer("refused", "parent"))
            /\ UNCHANGED <<p, pexp, drive, live, mark, idx, lane, parentFirst, tRun, shadow, lastP, lastC, env,
                           acts, cleanups, verdicts>>
       ELSE
       LET attached == q.parent = "p" /\ (idx.none \/ (RetakeFinished /\ idx.done))
           i1 == IF attached THEN Ref(p.gen) ELSE idx
           ag == p.gen
       IN
       IF lane THEN
            \* c's lane stopped: answered at once (answerOnStoppedLane)
            LET a == IF live = NoRun THEN Answer("error", "lane")
                     ELSE IF LaneChecks THEN LiveAnswer(q, live)
                     \* before: the parent checked, the request not
                     ELSE IF q.parent # "" /\ (q.parent # live.parent \/ q.pgen # live.pgen) THEN Answer("refused", "parent")
                     ELSE Answer("ok", "existing")
            IN /\ Respond(q, a)
               /\ idx' = IF attached /\ a.kind # "ok" THEN Detach(i1, ag) ELSE i1
               /\ UNCHANGED <<p, pexp, drive, live, mark, lane, parentFirst, tRun, shadow, lastP, lastC, env,
                              acts, cleanups, verdicts>>
       ELSE IF live # NoRun THEN
            \* c runs: answered by it
            LET a == LiveAnswer(q, live)
            IN /\ Respond(q, a)
               /\ idx' = IF attached /\ a.kind # "ok" THEN Detach(i1, ag) ELSE i1
               /\ UNCHANGED <<p, pexp, drive, live, mark, lane, parentFirst, tRun, shadow, lastP, lastC, env,
                              acts, cleanups, verdicts>>
       ELSE IF mark # NoRun /\ ~mark.exp THEN
            \* c finished meanwhile: answered by its marker; the place the
            \* attach took is given back
            LET a == FinishedAnswer(q, mark)
                \* of the parent run attached to: a marker with no parent
                \* generation recorded (NoGen, a run of its own's too) is of
                \* any run (childRef.of), so its parent is checked by id
                ofIt == (~MarkerParent \/ mark.parent = "p") /\ (mark.pgen = ag \/ mark.pgen = NoGen)
                restore == attached /\ RestorePlace /\ ofIt
                woken == restore /\ ~PlaceQuiet /\ drive = "parked"
            IN /\ Respond(q, a)
               /\ Judged(q, mark.gen, a)
               /\ idx' = IF ~attached THEN i1
                         ELSE IF RestorePlace /\ ofIt THEN [i1 EXCEPT !.done = TRUE]
                         ELSE IF RestorePlace \/ a.kind # "ok" THEN Detach(i1, ag)
                         ELSE i1
               /\ drive' = IF woken THEN "ready" ELSE drive
               \* the shadow: a refused submission's wake is taken out
               /\ shadow' = IF woken /\ a.kind = "ok" /\ shadow = "parked" THEN "ready" ELSE shadow
               /\ UNCHANGED <<p, pexp, live, mark, lane, parentFirst, tRun, lastP, lastC, env, acts, cleanups>>
       ELSE IF CallsByAge /\ q.parent = "p" /\ Old THEN
            \* to be made for P past its retention: refused, nothing made;
            \* the place the attach took is given back
            /\ Respond(q, Answer("refused", "expired"))
            /\ idx' = IF attached THEN Detach(i1, ag) ELSE i1
            /\ UNCHANGED <<p, pexp, drive, live, mark, lane, parentFirst, tRun, shadow, lastP, lastC, env,
                           acts, cleanups, verdicts>>
       ELSE MakeC(q, ag, i1)

----------------------------------------------------------------------------

Next ==
    \/ \E s \in Subs, req \in {"a", "b"}, kind \in {"sdk", "graph"} :
          lastC < MaxC /\ Submit(s, "p", req, kind)
    \/ \E s \in Subs : Rest(s)
    \/ FinishC \/ FinishP \/ Restart
    \/ \E req \in {"a", "b"}, kind \in {"sdk", "graph"} : Judge(req, kind)
    \/ ~Judges /\ \E s \in Subs, req \in {"a", "b"} : lastC < MaxC /\ SubmitRoot(s, req)
    \/ ~Judges /\ (CancelP \/ Elapse \/ SweepC \/ NewP \/ Park \/ StopLane)

Spec == Init /\ [][Next]_vars

\* Progress (docs/verification-model.ja.md, section 8): kairod takes up a
\* held submission, c's work returns, and P's drive tries its finish
\* again, while each can. Nothing else (submissions, restarts, cancels,
\* the time passing) is assumed to happen.
Fairness == /\ \A s \in Subs : WF_vars(Rest(s))
            /\ WF_vars(FinishC)
            /\ WF_vars(FinishP)
FairSpec == Spec /\ Fairness

----------------------------------------------------------------------------
(* The properties, KairoDomain's, on this model's facts. *)

\* No submission is held between its look and its rest.
Quiet == \A s \in Subs : subs[s].pc # "held"

\* c's run as P's index and kairod's records show it, and as the truth has it.
KVisible == live # NoRun \/ (mark # NoRun /\ ~mark.exp)
KRun == IF live # NoRun THEN Run("c", live.gen) ELSE Run("c", mark.gen)
TStarts == IF TFound
           THEN {[run |-> Run("c", tRun.gen), req |-> tRun.req, parent |-> tRun.parent, pgen |-> tRun.pgen,
                  origin |-> "replay"]}
           ELSE {}
LiveP == IF p.st = "running" THEN {PRun} ELSE {}
Seen == [r \in LiveP |-> IF Shows(idx) /\ KVisible THEN {KRun} ELSE {}]
Waits == [r \in LiveP |-> IF Shows(idx) /\ ~idx.done THEN (IF KVisible THEN {KRun} ELSE {Run("c", 0)}) ELSE {}]
TFinished == IF tRun # NoRun /\ tRun.st = "finished" THEN {Run("c", tRun.gen)} ELSE {}

ParentChild == Quiet => Consistent(LiveP, Seen, Waits, TStarts, [i \in {"p"} |-> PRun], TFinished)
RunIdentity == Identity(acts)
RefusalNoEffect == NoEffect(drive, shadow)
AnswersJustified == Justified(responses)
CleanupLocal == Local(cleanups)
VerdictsStable == Stable(verdicts)

\* P's drive is handed to no driver once P is past its retention (ADR 0105,
\* decision 2): no park (a driver taking it) then.
DriveWithheld == ~(op = <<"park">> /\ Old)

Safety == ParentChild /\ RunIdentity /\ RefusalNoEffect /\ AnswersJustified /\ CleanupLocal /\ VerdictsStable /\ DriveWithheld

\* P's run settles: it ends, or waits for what only outside can give (c's
\* lane stopped for good: its child cannot finish).
PStatus == IF p.st = "running" THEN "running" ELSE "completed"
PWait == IF lane THEN "stopped" ELSE IF ClaimsByAge /\ Old THEN "review" ELSE "none"
Progress == [](p.st = "running" => <>(Settled(PStatus, PWait)))

----------------------------------------------------------------------------
(* Witnesses: each is broken once what it names happened, giving a trace
   of it for the replay (the behaviours kairod must go through). *)

\* P's next run makes c once both expired.
NotMadeUnderTheNextRun == ~(p.gen = 2 /\ live # NoRun /\ live.parent = "p" /\ live.pgen = 2)
\* P, running at a restart, finishes after it, once its child finished.
NotFinishedAfterARestart ==
    ~("finished-after-restart" \in env /\ tRun # NoRun /\ tRun.st = "finished" /\ tRun.parent = "p")
\* The same record judged for the same request before a restart and after.
NotJudgedAcrossARestart ==
    ~(\E v1, v2 \in verdicts : v1.record = v2.record /\ v1.cond = v2.cond /\ ~v1.restarted /\ v2.restarted)

=============================================================================
