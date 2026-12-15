---------------------------- MODULE SdkRunIdentity ----------------------------
(* A run's identity (ADR 0097, ADR 0099): which run (run id and generation),
   which call (the call id), and whether it is the same request (a lossless
   digest of the input). Four invariants, to hold at once:

     StartInfoKept           a run goes on with the definition version and
                             input it started with;
     ResubmissionConsistent  a different request neither joins an existing
                             run nor uses an existing call's result;
     GenerationsApart        what is left of an earlier run of the id
                             changes no later run of it;
     ConfirmedResultReused   a correct replay never runs a finished call's
                             real effect again, and is never stopped at it.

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
     foreign        a run made at P's call id from outside (an explicit
                    parent, ADR 0065), with big2: a call-id collision.
    corrupt        a new-format record of a finished call loses its digest.
    restart        the processes restart: drives are lost, handlers' effects
                    go on, a finished call's input is no longer readable
                    (kairod's done marker keeps no input; ADR 0080).
    cancel, remove run 1 ends and its tree is removed; a submitter may then
                    make run 2: generations swap under a check through
                    kairod, and run 1's payment handler returns late.

   LegacyStart: run 1 began before the digest (decision 6) and P finished as
   a legacy-format record (no digest, no input), then the processes were
   upgraded and restarted: the replay reaches P after the upgrade.

   The rules (TRUE as decided; FALSE puts the old or rejected rule back):
     KeepStart        a run is driven with its start version and input
                      (decision 1). FALSE: a resubmission drives it with its
                      own request (#211's finding, in all four SDKs).
     CheckResubmit    a resubmission is checked with the start information
                      (decision 2). FALSE: it joins whatever runs.
     Lossless         inputs are compared without losing numbers (decision
                      3). FALSE: by the call-id canonical form.
     CheckCall        a replay reaching an existing call checks its start
                      information (decision 2). FALSE: by call id only.
     KeepDigest       the digest is kept while the result is (decision 6).
                      FALSE: only the input of an unfinished run can be read
                      (the draft #213 rejected).
     SameGen          through kairod, the check is of the generation the
                      send found (decision 2, 5). FALSE: of whatever is there.
     LegacyByFormat   the exception for records without a digest is only for
                      a record of the old format. FALSE: any missing digest.
     LegacyException  a replay uses a legacy record's result unchecked
                      (decision 6). FALSE: such a record is unverifiable.
     StopUnverifiable a mismatch or an unverifiable call stops the drive
                      with an error. FALSE: the call is made again.
     CheckGen         a handler's outcome applies to its own call only (ADR
                      0097). FALSE: to the call in its slot. *)
EXTENDS Naturals

CONSTANTS KeepStart, CheckResubmit, Lossless, CheckCall, KeepDigest,
          SameGen, LegacyByFormat, LegacyException, StopUnverifiable,
          CheckGen, LegacyStart

Inputs == {"big1", "big2", "small"}
Canon(i) == IF i \in {"big1", "big2"} THEN "big" ELSE i
Eq(a, b) == IF Lossless THEN a = b ELSE Canon(a) = Canon(b)
NeedsApproval(v, i) == v = "v1" /\ Canon(i) = "big"
Reqs == {[ver |-> "v1", in |-> "big1"], [ver |-> "v2", in |-> "big1"],
         [ver |-> "v1", in |-> "big2"], [ver |-> "v1", in |-> "small"]}
Subs == {"s2", "s3"}
Gens == {1, 2}
Slots == {"big", "small"}

NoReq == [ver |-> "none", in |-> "none"]
NoRun == [gen |-> 0, status |-> "none", ver |-> "none", in |-> "none", dg |-> "none"]
NoCall == [cg |-> 0, pgen |-> 0, status |-> "none", in |-> "none", orig |-> "none",
           dg |-> "none", fmt |-> "new"]
NoDrive == [pc |-> "none", ver |-> "none", in |-> "none"]
Fine == [bypass |-> FALSE, wrongPay |-> FALSE, badJoin |-> FALSE,
         foreignUsed |-> FALSE, crossed |-> FALSE, stuck |-> FALSE, twice |-> FALSE]

VARIABLES
    \* persisted: W's row (dg: its digest), the calls by slot (cg: the
    \* call's generation, pgen: its parent's, orig: the input it was made
    \* with, kept for the invariants only), the approvals by run
    w, calls, approved,
    \* in flight: payment handlers ([k, cg]); process-local: drives by run
    handlers, drives,
    \* the submitters; the environment's once-only steps
    subs, env,
    \* history: each run's start request, the last generation, the next
    \* call generation, payments by run, what went wrong, a result reused
    \* by a replay after a restart
    startOf, lastGen, nextCg, payCount, bad, reused,
    op

vars == <<w, calls, approved, handlers, drives, subs, env, startOf, lastGen,
          nextCg, payCount, bad, reused, op>>

Init ==
    /\ w = [gen |-> 1, status |-> "running", ver |-> "v1", in |-> "big1", dg |-> "big1"]
    /\ startOf = [g \in Gens |-> IF g = 1 THEN [ver |-> "v1", in |-> "big1"] ELSE NoReq]
    /\ lastGen = 1
    /\ subs = [s \in Subs |-> [st |-> "ready", seen |-> 0, ver |-> "none", in |-> "none"]]
    /\ handlers = {}
    /\ bad = Fine /\ reused = FALSE /\ op = <<"init">>
    /\ IF LegacyStart
       THEN /\ calls = [k \in Slots |-> IF k = "big"
                          THEN [cg |-> 1, pgen |-> 1, status |-> "done", in |-> "none",
                                orig |-> "big1", dg |-> "none", fmt |-> "legacy"]
                          ELSE NoCall]
            /\ approved = {1} /\ nextCg = 2
            /\ payCount = [g \in Gens |-> IF g = 1 THEN 1 ELSE 0]
            /\ drives = [g \in Gens |-> IF g = 1 THEN [pc |-> "idle", ver |-> "v1", in |-> "big1"]
                                         ELSE NoDrive]
            /\ env = [foreign |-> FALSE, corrupt |-> FALSE, restarted |-> TRUE]
       ELSE /\ calls = [k \in Slots |-> NoCall]
            /\ approved = {} /\ nextCg = 1
            /\ payCount = [g \in Gens |-> 0]
            /\ drives = [g \in Gens |-> IF g = 1 THEN [pc |-> "begin", ver |-> "v1", in |-> "big1"]
                                         ELSE NoDrive]
            /\ env = [foreign |-> FALSE, corrupt |-> FALSE, restarted |-> FALSE]

Live(g) == w.gen = g /\ w.status = "running"

\* What a record lets a reader compare: its digest, or, without one, its
\* input while it is readable; "lost" when a new-format digest is.
Available(r) ==
    IF r.dg = "lost" THEN "lost"
    ELSE IF KeepDigest /\ r.fmt = "new" THEN r.dg
    ELSE r.in

\* A replay of input `in` reaching the existing call r.
Verdict(r, in) ==
    IF ~CheckCall THEN "match"
    ELSE LET a == Available(r) IN
         IF a \in Inputs THEN (IF Eq(a, in) THEN "match" ELSE "mismatch")
         ELSE IF LegacyException /\ (r.fmt = "legacy" \/ ~LegacyByFormat) THEN "legacy"
         ELSE "unverifiable"

\* Run g's drive makes P in slot k with `in`: the payment goes out.
Create(g, k, in) ==
    /\ calls' = [calls EXCEPT ![k] = [cg |-> nextCg, pgen |-> g, status |-> "out", in |-> in,
                                      orig |-> in, dg |-> in, fmt |-> "new"]]
    /\ handlers' = handlers \cup {[k |-> k, cg |-> nextCg]}
    /\ nextCg' = nextCg + 1
    /\ payCount' = [payCount EXCEPT ![g] = @ + 1]
    /\ bad' = [bad EXCEPT
                 !.bypass = @ \/ (NeedsApproval(startOf[g].ver, startOf[g].in) /\ g \notin approved),
                 !.wrongPay = @ \/ in # startOf[g].in,
                 !.twice = @ \/ payCount[g] >= 1]
    /\ drives' = [drives EXCEPT ![g].pc = "waiting-p"]

\* Run g's drive takes r's result and completes W. `replay`: on reaching r,
\* not on waiting for the call it was waiting for.
Use(g, r, replay) ==
    /\ w' = [w EXCEPT !.status = "done", !.in = "none"]
    /\ drives' = [drives EXCEPT ![g].pc = "done"]
    /\ bad' = [bad EXCEPT !.foreignUsed = @ \/ (r.orig # drives[g].in /\ r.fmt # "legacy")]
    /\ reused' = (reused \/ (replay /\ env.restarted))

\* ---- the drive of run g ----

Begin(g) ==
    /\ Live(g) /\ drives[g].pc = "begin"
    /\ drives' = [drives EXCEPT ![g].pc =
                    IF NeedsApproval(drives[g].ver, drives[g].in) /\ g \notin approved
                    THEN "approval" ELSE "at-p"]
    /\ op' = <<"begin", g>>
    /\ UNCHANGED <<w, calls, approved, handlers, subs, env, startOf, lastGen, nextCg, payCount, bad, reused>>

\* A person approves run g; its drive goes on to P.
Approve(g) ==
    /\ Live(g) /\ drives[g].pc = "approval"
    /\ approved' = approved \cup {g}
    /\ drives' = [drives EXCEPT ![g].pc = "at-p"]
    /\ op' = <<"approve", g>>
    /\ UNCHANGED <<w, calls, handlers, subs, env, startOf, lastGen, nextCg, payCount, bad, reused>>

Reach(g) ==
    /\ Live(g) /\ drives[g].pc = "at-p"
    /\ LET d == drives[g]
           k == Canon(d.in)
           r == calls[k]
       IN IF r.status = "none"
          THEN Create(g, k, d.in) /\ UNCHANGED <<w, reused>>
          ELSE LET v == Verdict(r, d.in) IN
               IF v \in {"match", "legacy"}
               THEN IF r.status = "done"
                    THEN Use(g, r, TRUE) /\ UNCHANGED <<calls, handlers, nextCg, payCount>>
                    ELSE /\ drives' = [drives EXCEPT ![g].pc = "waiting-p"]
                         /\ UNCHANGED <<w, calls, handlers, nextCg, payCount, bad, reused>>
               ELSE IF StopUnverifiable
                    THEN /\ drives' = [drives EXCEPT ![g].pc = "stopped"]
                         \* stopped at its own call, intact: a correct replay
                         /\ bad' = [bad EXCEPT !.stuck = @ \/
                                      (r.pgen = g /\ r.orig = d.in /\ r.dg # "lost")]
                         /\ UNCHANGED <<w, calls, handlers, nextCg, payCount, reused>>
                    ELSE Create(g, k, d.in) /\ UNCHANGED <<w, reused>>
    /\ op' = <<"reach", g>>
    /\ UNCHANGED <<approved, subs, env, startOf, lastGen>>

WaitP(g) ==
    /\ Live(g) /\ drives[g].pc = "waiting-p"
    /\ calls[Canon(drives[g].in)].status = "done"
    /\ Use(g, calls[Canon(drives[g].in)], FALSE)
    /\ op' = <<"wait-p", g>>
    /\ UNCHANGED <<calls, approved, handlers, subs, env, startOf, lastGen, nextCg, payCount>>

\* After a restart, a drive of a running run begins again from its row.
Resume(g) ==
    /\ Live(g) /\ drives[g].pc = "idle"
    /\ drives' = [drives EXCEPT ![g] = [pc |-> "begin", ver |-> w.ver, in |-> w.in]]
    /\ op' = <<"resume", g>>
    /\ UNCHANGED <<w, calls, approved, handlers, subs, env, startOf, lastGen, nextCg, payCount, bad, reused>>

\* ---- payment handlers ----

\* The handler of call generation h.cg returns: the payment went through.
Complete(h) ==
    /\ h \in handlers
    /\ handlers' = handlers \ {h}
    /\ LET r == calls[h.k]
           applies == r.status = "out" /\ (~CheckGen \/ r.cg = h.cg)
       IN /\ calls' = IF applies
                      THEN [calls EXCEPT ![h.k] = [r EXCEPT !.status = "done", !.in = "none"]]
                      ELSE calls
          /\ bad' = [bad EXCEPT !.crossed = @ \/ (applies /\ r.cg # h.cg)]
    /\ op' = <<"complete", h.cg>>
    /\ UNCHANGED <<w, approved, drives, subs, env, startOf, lastGen, nextCg, payCount, reused>>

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
    /\ UNCHANGED <<calls, approved, handlers, env, nextCg, payCount, bad, reused>>

\* The submitter that found run `seen` checks its request: joins it, or is
\* refused (a mismatch, or unverifiable).
Check(s) ==
    /\ subs[s].st = "submitted"
    /\ LET sb == subs[s]
           a == IF KeepDigest THEN w.dg ELSE w.in
           v == IF SameGen /\ w.gen # sb.seen THEN "unverifiable"
                ELSE IF ~CheckResubmit THEN "match"
                ELSE IF a \notin Inputs THEN "unverifiable"
                ELSE IF Eq(a, sb.in) THEN "match" ELSE "mismatch"
       IN IF v = "match"
          THEN /\ subs' = [subs EXCEPT ![s].st = "joined"]
               /\ bad' = [bad EXCEPT !.badJoin = @ \/ startOf[sb.seen].in # sb.in]
               /\ drives' = IF ~KeepStart /\ Live(sb.seen)
                            THEN [drives EXCEPT ![sb.seen] = [pc |-> "begin", ver |-> sb.ver, in |-> sb.in]]
                            ELSE drives
          ELSE /\ subs' = [subs EXCEPT ![s].st = "rejected"]
               /\ UNCHANGED <<bad, drives>>
    /\ op' = <<"check", s>>
    /\ UNCHANGED <<w, calls, approved, handlers, env, startOf, lastGen, nextCg, payCount, reused>>

\* ---- the environment ----

Foreign ==
    /\ ~env.foreign /\ w.status = "running" /\ calls["big"].status = "none"
    /\ calls' = [calls EXCEPT !["big"] = [cg |-> nextCg, pgen |-> w.gen, status |-> "out", in |-> "big2",
                                          orig |-> "big2", dg |-> "big2", fmt |-> "new"]]
    /\ handlers' = handlers \cup {[k |-> "big", cg |-> nextCg]}
    /\ nextCg' = nextCg + 1
    /\ env' = [env EXCEPT !.foreign = TRUE]
    /\ op' = <<"foreign">>
    /\ UNCHANGED <<w, approved, drives, subs, startOf, lastGen, payCount, bad, reused>>

Corrupt(k) ==
    /\ ~env.corrupt /\ calls[k].status = "done" /\ calls[k].fmt = "new"
    /\ calls' = [calls EXCEPT ![k].dg = "lost"]
    /\ env' = [env EXCEPT !.corrupt = TRUE]
    /\ op' = <<"corrupt", k>>
    /\ UNCHANGED <<w, approved, handlers, drives, subs, startOf, lastGen, nextCg, payCount, bad, reused>>

Restart ==
    /\ ~env.restarted
    /\ env' = [env EXCEPT !.restarted = TRUE]
    /\ drives' = [g \in Gens |-> IF drives[g].pc \in {"begin", "approval", "at-p", "waiting-p"}
                                 THEN [drives[g] EXCEPT !.pc = "idle"] ELSE drives[g]]
    /\ op' = <<"restart">>
    /\ UNCHANGED <<w, calls, approved, handlers, subs, startOf, lastGen, nextCg, payCount, bad, reused>>

Cancel ==
    /\ w.gen = 1 /\ w.status = "running"
    /\ w' = [w EXCEPT !.status = "cancelled"]
    /\ op' = <<"cancel">>
    /\ UNCHANGED <<calls, approved, handlers, drives, subs, env, startOf, lastGen, nextCg, payCount, bad, reused>>

\* The finished tree is removed (ADR 0054): W's row and its calls.
Remove ==
    /\ w.gen # 0 /\ w.status \in {"cancelled", "done"}
    /\ w' = NoRun
    /\ calls' = [k \in Slots |-> IF calls[k].pgen = w.gen THEN NoCall ELSE calls[k]]
    /\ op' = <<"remove">>
    /\ UNCHANGED <<approved, handlers, drives, subs, env, startOf, lastGen, nextCg, payCount, bad, reused>>

Next ==
    \/ \E g \in Gens : Begin(g) \/ Approve(g) \/ Reach(g) \/ WaitP(g) \/ Resume(g)
    \/ \E h \in handlers : Complete(h)
    \/ \E s \in Subs, req \in Reqs : Submit(s, req)
    \/ \E s \in Subs : Check(s)
    \/ Foreign \/ (\E k \in Slots : Corrupt(k)) \/ Restart \/ Cancel \/ Remove

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ w.gen \in 0..2 /\ lastGen \in 1..2 /\ nextCg \in 1..6
    /\ \A g \in Gens : payCount[g] \in 0..3
    /\ approved \subseteq Gens

\* Run g pays only with its start input, and only once approved if its
\* start needs approval (the resubmission that skipped the wait, #211).
StartInfoKept == ~bad.wrongPay /\ ~bad.bypass

\* A submitter joins only a run started with its input; a drive uses only
\* the result of a call made with its input (but a legacy record's).
ResubmissionConsistent == ~bad.badJoin /\ ~bad.foreignUsed

\* An earlier run's late outcome changes no later run's call.
GenerationsApart == ~bad.crossed

\* A run's payment goes out once; a correct replay is not stopped at it.
ConfirmedResultReused == ~bad.twice /\ ~bad.stuck

RunIdentity == StartInfoKept /\ ResubmissionConsistent /\ GenerationsApart /\ ConfirmedResultReused

\* For the positive witness: violated once a replay after a restart reused
\* a finished payment and W completed.
NotReusedAndCompleted == ~(reused /\ w.status = "done")
=============================================================================
