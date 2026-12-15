---------------------------- MODULE SdkRunIdentity ----------------------------
(* A run's identity (ADR 0097, ADR 0099): which run (run id and generation),
   which call (the call id), and whether it is the same request (a lossless
   digest of the input). Four invariants, to hold at once:

     StartInfoKept           a run's effects are of the definition version
                             and input it started with;
     ResubmissionConsistent  a submitter joins only a run of its input, and
                             is not refused one; a drive takes only the
                             result of a call it can tell is of its request;
     GenerationsApart        a join, a call taken, an outcome applied and a
                             result returned are each of one generation, the
                             one they are for;
     ConfirmedResultReused   a run's payment goes out once, and a correct
                             replay is not stopped at it.

   The model keeps three things apart. The rules (the constants below) are
   how the implementation decides. What happened is recorded as facts:
   joins, refusals, reads of a call, payments, outcomes applied, results
   returned to a submitter. The
   invariants judge the facts against the truth (each run's start request,
   each record's input and digest), never through a rule: a rule that
   decides wrongly is found by the facts it leaves.

   Workflow W (id "w"), at version v1, waits for a person's approval when its
   input is big (no approval at v2, or for a small input), then calls P, a
   payment (a real effect), with its input, and completes with P's result.
   P's call id comes from the input's canonical JSON, the call-id rules
   (ADR 0049), which do not tell 9007199254740992 (big1) from
   9007199254740993 (big2): both are the slot "big". The lossless digest
   (ADR 0099, decision 6) tells them apart; in the model, the digest of an
   input is the input itself.

   Run 1 of W, input big1 at v1, is running at the start. Around it:
     submit, check  two submitters each send W's id once, with a request of
                    Reqs. Through kairod, the send (the run's generation
                    found, or a run made) and the check of the start
                    information are two operations; in the embedded SDK they
                    are one transaction, a behaviour the model contains.
                    Concurrent sends: one makes the run, the other checks.
     return         a submitter that made or joined a run gets its result
                    once the run of W there has finished: what a user of Run
                    is given. Between its check and its return, the run may
                    have ended and been removed, and another made (cancel,
                    remove, submit), in the embedded SDK as through kairod.
     foreign        a run made at P's call id from outside (an explicit
                    parent, ADR 0065), with big2: a call-id collision.
     corrupt        a new-format record of a finished call loses its digest.
     restart        the processes restart: drives are lost, handlers' effects
                    go on, a finished call's input is no longer readable
                    (kairod's done marker keeps no input; ADR 0080).
     cancel, remove run 1 ends and its tree is removed; a submitter may then
                    make run 2: generations swap under a check through
                    kairod, and a handler of run 1's tree returns late.

   ForeignRun: the environment includes `foreign`. FALSE leaves only W's own
   calls, so a counterexample cannot lean on a different input: a rule that
   takes a record it cannot tell is found even when the input is the same.

   StartInputOnly: the submitters send run 1's start input only, so a
   counterexample cannot lean on a different input either: a join decided
   by another generation is found even when both generations have the input.

   LegacyStart: run 1 began before the digest (decision 6) and P finished as
   a legacy-format record (no digest, no input), then the processes were
   upgraded and restarted: the replay reaches P after the upgrade.

   The rules (TRUE as decided; FALSE puts an old, rejected or wrong rule
   back):
     KeepStart        a run is driven with its start version and input
                      (decision 1). FALSE: a resubmission drives it with its
                      own request (#211's finding, in all four SDKs).
     CheckResubmit    a resubmission is checked with the start information
                      (decision 2). FALSE: it joins whatever runs.
     Lossless         inputs are compared without losing numbers (decision
                      3). FALSE: by the call-id canonical form.
     VersionOnlyJoins a resubmission differing only in version joins, the
                      run going on at its start version (decision 2).
                      FALSE: the version is compared too.
     RefuseLeavesRun  a refused resubmission changes nothing of the run it
                      found (decision 2). FALSE: refusing it cancels that
                      run.
     CheckCall        a replay reaching an existing call checks its start
                      information (decision 2). FALSE: by call id only.
     KeepDigest       the digest is kept while the result is (decision 6).
                      FALSE: only the input of an unfinished run can be read
                      (the draft #213 rejected).
     SameGen          through kairod, the check is of the generation the
                      send found (decision 2, 5). FALSE: of whatever is there.
     SameGenAlways    that generation check is made whatever the inputs.
                      FALSE: only when the inputs differ (equal inputs taken
                      as the same run).
     LostIsUnverifiable a new-format record whose digest is lost is
                      unverifiable (decision 6). FALSE: nothing contradicts
                      the request, so it is taken.
     LegacyByFormat   the exception for records without a digest is only for
                      a record of the old format. FALSE: any missing digest.
     LegacyException  a replay uses a legacy record's result unchecked
                      (decision 6). FALSE: such a record is unverifiable.
     StopUnverifiable a mismatch or an unverifiable call stops the drive
                      with an error. FALSE: the call is made again.
     CheckGen         a handler's outcome applies to its own call only (ADR
                      0097). FALSE: to the call in its slot.
     CheckReturnGen   a submitter is given the result of the generation it
                      made or joined (decision 2): another there is an
                      error. FALSE: the result of whatever run of W is there
                      (#216's finding). *)
EXTENDS Naturals, FiniteSets

CONSTANTS KeepStart, CheckResubmit, Lossless, VersionOnlyJoins, CheckCall,
          KeepDigest, SameGen, SameGenAlways, LostIsUnverifiable,
          LegacyByFormat, LegacyException, StopUnverifiable, CheckGen,
          RefuseLeavesRun, CheckReturnGen, LegacyStart, ForeignRun, StartInputOnly

Inputs == {"big1", "big2", "small"}
Canon(i) == IF i \in {"big1", "big2"} THEN "big" ELSE i
Eq(a, b) == IF Lossless THEN a = b ELSE Canon(a) = Canon(b)
NeedsApproval(v, i) == v = "v1" /\ Canon(i) = "big"
AllReqs == {[ver |-> "v1", in |-> "big1"], [ver |-> "v2", in |-> "big1"],
            [ver |-> "v1", in |-> "big2"], [ver |-> "v1", in |-> "small"]}
Reqs == IF StartInputOnly THEN {q \in AllReqs : q.in = "big1"} ELSE AllReqs
Subs == {"s2", "s3"}
Gens == {1, 2}
Slots == {"big", "small"}

NoReq == [ver |-> "none", in |-> "none"]
NoRun == [gen |-> 0, status |-> "none", ver |-> "none", in |-> "none", dg |-> "none"]
NoCall == [cg |-> 0, pgen |-> 0, status |-> "none", in |-> "none", orig |-> "none",
           dg |-> "none", fmt |-> "new"]
NoDrive == [pc |-> "none", ver |-> "none", in |-> "none"]

VARIABLES
    \* persisted: W's row (dg: its digest), the calls by slot (cg: the
    \* call's generation, pgen: its parent's, orig: the input it was made
    \* with, the truth the invariants judge by), the approvals by run
    w, calls, approved,
    \* in flight: payment handlers ([k, cg]); process-local: drives by run
    handlers, drives,
    \* the submitters; the environment's once-only steps
    subs, env,
    \* the truth: each run's start request; counters
    startOf, lastGen, nextCg,
    \* the facts: what happened, not what a rule judged
    joins, refusals, reads, pays, applies, returns,
    \* for the positive witness: a replay after a restart took a result
    reused,
    op

vars == <<w, calls, approved, handlers, drives, subs, env, startOf, lastGen,
          nextCg, joins, refusals, reads, pays, applies, returns, reused, op>>

facts == <<joins, refusals, reads, pays, applies, returns>>

Init ==
    /\ w = [gen |-> 1, status |-> "running", ver |-> "v1", in |-> "big1", dg |-> "big1"]
    /\ startOf = [g \in Gens |-> IF g = 1 THEN [ver |-> "v1", in |-> "big1"] ELSE NoReq]
    /\ lastGen = 1
    /\ subs = [s \in Subs |-> [st |-> "ready", seen |-> 0, ver |-> "none", in |-> "none"]]
    /\ handlers = {}
    /\ joins = {} /\ refusals = {} /\ reads = {} /\ applies = {} /\ returns = {}
    /\ reused = FALSE /\ op = <<"init">>
    /\ IF LegacyStart
       THEN /\ calls = [k \in Slots |-> IF k = "big"
                          THEN [cg |-> 1, pgen |-> 1, status |-> "done", in |-> "none",
                                orig |-> "big1", dg |-> "none", fmt |-> "legacy"]
                          ELSE NoCall]
            /\ approved = {1} /\ nextCg = 2
            /\ pays = {[g |-> 1, cg |-> 1, ver |-> "v1", in |-> "big1", approved |-> TRUE]}
            /\ drives = [g \in Gens |-> IF g = 1 THEN [pc |-> "idle", ver |-> "v1", in |-> "big1"]
                                         ELSE NoDrive]
            /\ env = [foreign |-> FALSE, corrupt |-> FALSE, restarted |-> TRUE]
       ELSE /\ calls = [k \in Slots |-> NoCall]
            /\ approved = {} /\ nextCg = 1
            /\ pays = {}
            /\ drives = [g \in Gens |-> IF g = 1 THEN [pc |-> "begin", ver |-> "v1", in |-> "big1"]
                                         ELSE NoDrive]
            /\ env = [foreign |-> FALSE, corrupt |-> FALSE, restarted |-> FALSE]

Live(g) == w.gen = g /\ w.status = "running"

\* ---- the rules ----

\* What a record lets a reader compare: its digest, or, without one, its
\* input while it is readable; "lost" when a new-format digest is.
Available(r) ==
    IF r.dg = "lost" THEN "lost"
    ELSE IF KeepDigest /\ r.fmt = "new" THEN r.dg
    ELSE r.in

\* A replay of input `in` reaching the existing call r: "match" and
\* "legacy" take it.
Verdict(r, in) ==
    IF ~CheckCall THEN "match"
    ELSE LET a == Available(r) IN
         IF a = "lost" /\ ~LostIsUnverifiable THEN "match"
         ELSE IF a \in Inputs THEN (IF Eq(a, in) THEN "match" ELSE "mismatch")
         ELSE IF LegacyException /\ (r.fmt = "legacy" \/ ~LegacyByFormat) THEN "legacy"
         ELSE "unverifiable"

\* A submitter that found run `seen` checks request sb against what is
\* there now.
CheckVerdict(sb) ==
    LET a == IF KeepDigest THEN w.dg ELSE w.in IN
    IF SameGen /\ w.gen # sb.seen /\ (SameGenAlways \/ ~(a \in Inputs /\ Eq(a, sb.in)))
    THEN "unverifiable"
    ELSE IF ~CheckResubmit THEN "match"
    ELSE IF a \notin Inputs THEN "unverifiable"
    ELSE IF Eq(a, sb.in) /\ (VersionOnlyJoins \/ w.ver = sb.ver) THEN "match"
    ELSE "mismatch"

\* ---- the drive of run g ----

\* Run g's drive makes P in slot k with `in`: the payment goes out.
Create(g, k, d) ==
    /\ calls' = [calls EXCEPT ![k] = [cg |-> nextCg, pgen |-> g, status |-> "out", in |-> d.in,
                                      orig |-> d.in, dg |-> d.in, fmt |-> "new"]]
    /\ handlers' = handlers \cup {[k |-> k, cg |-> nextCg]}
    /\ nextCg' = nextCg + 1
    /\ pays' = pays \cup {[g |-> g, cg |-> nextCg, ver |-> d.ver, in |-> d.in, approved |-> g \in approved]}
    /\ drives' = [drives EXCEPT ![g].pc = "waiting-p"]

\* Run g's drive takes r's result and completes W. `replay`: on reaching r,
\* not on waiting for the call it was waiting for.
Use(g, replay) ==
    /\ w' = [w EXCEPT !.status = "done", !.in = "none"]
    /\ drives' = [drives EXCEPT ![g].pc = "done"]
    /\ reused' = (reused \/ (replay /\ env.restarted))

Begin(g) ==
    /\ Live(g) /\ drives[g].pc = "begin"
    /\ drives' = [drives EXCEPT ![g].pc =
                    IF NeedsApproval(drives[g].ver, drives[g].in) /\ g \notin approved
                    THEN "approval" ELSE "at-p"]
    /\ op' = <<"begin", g>>
    /\ UNCHANGED <<w, calls, approved, handlers, subs, env, startOf, lastGen, nextCg, facts, reused>>

\* A person approves run g; its drive goes on to P.
Approve(g) ==
    /\ Live(g) /\ drives[g].pc = "approval"
    /\ approved' = approved \cup {g}
    /\ drives' = [drives EXCEPT ![g].pc = "at-p"]
    /\ op' = <<"approve", g>>
    /\ UNCHANGED <<w, calls, handlers, subs, env, startOf, lastGen, nextCg, facts, reused>>

Reach(g) ==
    /\ Live(g) /\ drives[g].pc = "at-p"
    /\ LET d == drives[g]
           k == Canon(d.in)
           r == calls[k]
           v == Verdict(r, d.in)
           took == v \in {"match", "legacy"}
           read == [g |-> g, din |-> d.in, pgen |-> r.pgen, fmt |-> r.fmt, dg |-> r.dg,
                    rin |-> r.in, orig |-> r.orig, took |-> took, changed |-> FALSE]
       IN IF r.status = "none"
          THEN Create(g, k, d) /\ UNCHANGED <<w, reads, reused>>
          ELSE /\ IF took
                  THEN IF r.status = "done"
                       THEN Use(g, TRUE) /\ UNCHANGED <<calls, handlers, nextCg, pays>>
                       ELSE /\ drives' = [drives EXCEPT ![g].pc = "waiting-p"]
                            /\ UNCHANGED <<w, calls, handlers, nextCg, pays, reused>>
                  ELSE IF StopUnverifiable
                       THEN /\ drives' = [drives EXCEPT ![g].pc = "stopped"]
                            /\ UNCHANGED <<w, calls, handlers, nextCg, pays, reused>>
                       ELSE Create(g, k, d) /\ UNCHANGED <<w, reused>>
               \* the record read, before and after the step
               /\ reads' = reads \cup {[read EXCEPT !.changed = calls'[k] # r]}
    /\ op' = <<"reach", g>>
    /\ UNCHANGED <<approved, subs, env, startOf, lastGen, joins, refusals, applies, returns>>

WaitP(g) ==
    /\ Live(g) /\ drives[g].pc = "waiting-p"
    /\ calls[Canon(drives[g].in)].status = "done"
    /\ Use(g, FALSE)
    /\ op' = <<"wait-p", g>>
    /\ UNCHANGED <<calls, approved, handlers, subs, env, startOf, lastGen, nextCg, facts>>

\* After a restart, a drive of a running run begins again from its row.
Resume(g) ==
    /\ Live(g) /\ drives[g].pc = "idle"
    /\ drives' = [drives EXCEPT ![g] = [pc |-> "begin", ver |-> w.ver, in |-> w.in]]
    /\ op' = <<"resume", g>>
    /\ UNCHANGED <<w, calls, approved, handlers, subs, env, startOf, lastGen, nextCg, facts, reused>>

\* ---- payment handlers ----

\* The handler of call generation h.cg returns: the payment went through.
Complete(h) ==
    /\ h \in handlers
    /\ handlers' = handlers \ {h}
    /\ LET r == calls[h.k]
           applied == r.status = "out" /\ (~CheckGen \/ r.cg = h.cg)
       IN /\ calls' = IF applied
                      THEN [calls EXCEPT ![h.k] = [r EXCEPT !.status = "done", !.in = "none"]]
                      ELSE calls
          /\ applies' = IF applied THEN applies \cup {[of |-> h.cg, to |-> r.cg]} ELSE applies
    /\ op' = <<"complete", h.cg>>
    /\ UNCHANGED <<w, approved, drives, subs, env, startOf, lastGen, nextCg, joins, refusals, reads, pays, returns, reused>>

\* ---- submitters ----

Submit(s, req) ==
    /\ subs[s].st = "ready"
    /\ IF w.gen = 0
       THEN /\ lastGen < 2
            /\ LET g == lastGen + 1 IN
               /\ w' = [gen |-> g, status |-> "running", ver |-> req.ver, in |-> req.in, dg |-> req.in]
               /\ startOf' = [startOf EXCEPT ![g] = req]
               /\ drives' = [drives EXCEPT ![g] = [pc |-> "begin", ver |-> req.ver, in |-> req.in]]
               /\ lastGen' = g
               /\ subs' = [subs EXCEPT ![s] = [st |-> "created", seen |-> g, ver |-> req.ver, in |-> req.in]]
       ELSE /\ subs' = [subs EXCEPT ![s] = [st |-> "submitted", seen |-> w.gen, ver |-> req.ver, in |-> req.in]]
            /\ UNCHANGED <<w, startOf, drives, lastGen>>
    /\ op' = <<"submit", s, req.ver, req.in>>
    /\ UNCHANGED <<calls, approved, handlers, env, nextCg, facts, reused>>

\* Everything that belongs to the runs of W: their rows, calls and results,
\* approvals, drives and handlers in flight. A refusal must leave it as it
\* was: the fact compares it before and after the operation (the whole
\* step: in the embedded SDK one transaction, through kairod the check).
RunState == <<w, calls, approved, drives, handlers>>

\* The submitter that found run `seen` checks its request: joins it, or is
\* refused (a mismatch, or unverifiable).
Check(s) ==
    /\ subs[s].st = "submitted"
    /\ UNCHANGED <<calls, approved, handlers, env, startOf, lastGen, nextCg, reads, pays, applies, returns, reused>>
    /\ LET sb == subs[s]
           fact == [seen |-> sb.seen, checked |-> w.gen, in |-> sb.in, changed |-> FALSE]
       IN IF CheckVerdict(sb) = "match"
          THEN /\ subs' = [subs EXCEPT ![s].st = "joined"]
               /\ joins' = joins \cup {fact}
               /\ drives' = IF ~KeepStart /\ Live(sb.seen)
                            THEN [drives EXCEPT ![sb.seen] = [pc |-> "begin", ver |-> sb.ver, in |-> sb.in]]
                            ELSE drives
               /\ UNCHANGED <<w, refusals>>
          ELSE /\ subs' = [subs EXCEPT ![s].st = "rejected"]
               /\ w' = IF ~RefuseLeavesRun /\ w.status = "running"
                       THEN [w EXCEPT !.status = "cancelled"] ELSE w
               /\ UNCHANGED <<joins, drives>>
               /\ refusals' = refusals \cup {[fact EXCEPT !.changed = RunState' # RunState]}
    /\ op' = <<"check", s>>

\* The submitter that made or joined run `seen` is given a result: once the
\* run of W there has finished, or (the rule) at once an error if it is
\* another run. "lost": given no result (the error).
Return(s) ==
    /\ subs[s].st \in {"created", "joined"}
    /\ LET sb == subs[s]
           same == w.gen = sb.seen
       IN /\ \/ w.status \in {"done", "cancelled"}
             \/ CheckReturnGen /\ ~same
          /\ IF same \/ ~CheckReturnGen
             THEN /\ subs' = [subs EXCEPT ![s].st = "returned"]
                  /\ returns' = returns \cup {[of |-> sb.seen, from |-> w.gen, status |-> w.status]}
             ELSE /\ subs' = [subs EXCEPT ![s].st = "lost"]
                  /\ UNCHANGED returns
    /\ op' = <<"return", s>>
    /\ UNCHANGED <<w, calls, approved, handlers, drives, env, startOf, lastGen, nextCg,
                   joins, refusals, reads, pays, applies, reused>>

\* ---- the environment ----

Foreign ==
    /\ ForeignRun /\ ~env.foreign /\ w.status = "running" /\ calls["big"].status = "none"
    /\ calls' = [calls EXCEPT !["big"] = [cg |-> nextCg, pgen |-> w.gen, status |-> "out", in |-> "big2",
                                          orig |-> "big2", dg |-> "big2", fmt |-> "new"]]
    /\ handlers' = handlers \cup {[k |-> "big", cg |-> nextCg]}
    /\ nextCg' = nextCg + 1
    /\ env' = [env EXCEPT !.foreign = TRUE]
    /\ op' = <<"foreign">>
    /\ UNCHANGED <<w, approved, drives, subs, startOf, lastGen, facts, reused>>

Corrupt(k) ==
    /\ ~env.corrupt /\ calls[k].status = "done" /\ calls[k].fmt = "new"
    /\ calls' = [calls EXCEPT ![k].dg = "lost"]
    /\ env' = [env EXCEPT !.corrupt = TRUE]
    /\ op' = <<"corrupt", k>>
    /\ UNCHANGED <<w, approved, handlers, drives, subs, startOf, lastGen, nextCg, facts, reused>>

Restart ==
    /\ ~env.restarted
    /\ env' = [env EXCEPT !.restarted = TRUE]
    /\ drives' = [g \in Gens |-> IF drives[g].pc \in {"begin", "approval", "at-p", "waiting-p"}
                                 THEN [drives[g] EXCEPT !.pc = "idle"] ELSE drives[g]]
    /\ op' = <<"restart">>
    /\ UNCHANGED <<w, calls, approved, handlers, subs, startOf, lastGen, nextCg, facts, reused>>

Cancel ==
    /\ w.gen = 1 /\ w.status = "running"
    /\ w' = [w EXCEPT !.status = "cancelled"]
    /\ op' = <<"cancel">>
    /\ UNCHANGED <<calls, approved, handlers, drives, subs, env, startOf, lastGen, nextCg, facts, reused>>

\* The finished tree is removed (ADR 0054): W's row and its calls.
Remove ==
    /\ w.gen # 0 /\ w.status \in {"cancelled", "done"}
    /\ w' = NoRun
    /\ calls' = [k \in Slots |-> IF calls[k].pgen = w.gen THEN NoCall ELSE calls[k]]
    /\ op' = <<"remove">>
    /\ UNCHANGED <<approved, handlers, drives, subs, env, startOf, lastGen, nextCg, facts, reused>>

Next ==
    \/ \E g \in Gens : Begin(g) \/ Approve(g) \/ Reach(g) \/ WaitP(g) \/ Resume(g)
    \/ \E h \in handlers : Complete(h)
    \/ \E s \in Subs, req \in Reqs : Submit(s, req)
    \/ \E s \in Subs : Check(s) \/ Return(s)
    \/ Foreign \/ (\E k \in Slots : Corrupt(k)) \/ Restart \/ Cancel \/ Remove

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ w.gen \in 0..2 /\ lastGen \in 1..2 /\ nextCg \in 1..6
    /\ approved \subseteq Gens

\* ---- the invariants: facts judged against the truth ----

\* A record of a call tells its request: its new-format digest, intact;
\* or, a confirmed legacy record, its input while readable.
Tells(x) == x.fmt = "new" /\ x.dg = x.orig

\* A record a drive may take: it tells the drive's request; or a confirmed
\* legacy record, the exception (decision 6), unless its input is readable
\* and is another.
Takeable(x) ==
    \/ Tells(x) /\ x.orig = x.din
    \/ x.fmt = "legacy" /\ (x.rin \in Inputs => x.rin = x.din)

\* A record a correct replay must take: its own call, and one it can tell
\* is (or the legacy exception covers).
Owed(x) == x.pgen = x.g /\ x.orig = x.din /\ (Tells(x) \/ x.fmt = "legacy")

\* Run g's payments are of its start version and input, and only once
\* approved if its start needs approval (the resubmission that skipped the
\* wait, #211).
StartInfoKept ==
    \A p \in pays :
        /\ p.in = startOf[p.g].in /\ p.ver = startOf[p.g].ver
        /\ NeedsApproval(startOf[p.g].ver, startOf[p.g].in) => p.approved

\* A submitter joins only a run started with its input, and is not refused
\* by its own run started with it; a refusal changes nothing of the runs; a
\* drive takes only a record it may, and one it does not take it leaves as
\* it was.
ResubmissionConsistent ==
    /\ \A j \in joins : startOf[j.seen].in = j.in
    /\ \A r \in refusals : ~(r.checked = r.seen /\ startOf[r.seen].in = r.in)
    /\ \A r \in refusals : ~r.changed
    /\ \A x \in reads : x.took => Takeable(x)
    /\ \A x \in reads : ~x.took => ~x.changed

\* A join is decided by the generation it joins; a drive takes a call of
\* its own run; an outcome applies to its own call; a submitter is given
\* the result of the run it made or joined.
GenerationsApart ==
    /\ \A j \in joins : j.checked = j.seen
    /\ \A x \in reads : x.took => x.pgen = x.g
    /\ \A a \in applies : a.of = a.to
    /\ \A r \in returns : r.from = r.of

\* A run's payment goes out once; a correct replay is not stopped at it.
ConfirmedResultReused ==
    /\ \A g \in Gens : Cardinality({p \in pays : p.g = g}) <= 1
    /\ \A x \in reads : Owed(x) => x.took

RunIdentity == StartInfoKept /\ ResubmissionConsistent /\ GenerationsApart /\ ConfirmedResultReused

\* For the positive witness: violated once a replay after a restart reused
\* a finished payment and W completed.
NotReusedAndCompleted == ~(reused /\ w.status = "done")
=============================================================================
