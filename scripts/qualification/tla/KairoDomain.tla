----------------------------- MODULE KairoDomain -----------------------------
(* The domain's common definitions (docs/verification-model.ja.md, sections
   2 and 3): the vocabulary of facts, and the properties judged on them.

   This module has no state and no rules. A verification model (RunTree,
   SdkResult) keeps its own state, which may be an implementation's (shards,
   the children index, markers, leases, transactions, HTTP), records what
   happened as facts in this vocabulary, and judges them with these
   operators. Only what keeps its meaning if kairod's internals change is
   defined here: which run an operation is of, which runs are a parent
   run's children, a confirmed result, a refusal and its reason, expiry,
   and what waits justify a run not going on.

   Every property is judged on facts against the truth (what was started,
   for which request, under which parent run), never through a model's
   decision rules: a rule that is wrong must not make its own judgment
   right.

   Facts:
     Run        a run of an id: [id, gen]. NoGen is "no generation
                recorded" (a record made before generations, ADR 0092,
                0097); a run always has one.
     Start      a run's start as it truly was: [run, req, parent, pgen,
                origin]. parent is the parent's id ("" none); pgen the
                generation of the parent run it was made under, as
                recorded (NoGen: none recorded); origin who made it
                ("replay" of its parent, "outside").
     Act        an operation that changed something of a run: [op,
                target, applied]: the run it was for, and the run it
                changed. ops: "result" (given back to a submitter),
                "wake" (a parent's drive), "attach", "detach", "done" (a
                child's place among a parent run's children), "drive".
     Response   what was answered to an operation: [op, kind, reason,
                allowed]. kind "ok", "refused" or "error"; reason the one
                given ("" for "ok"); allowed the answers the truth allows
                then, as a set of [kind, reason]: a model computes it from
                the truth (the run's start request against the one
                submitted, its parent run, the unsettled children, the
                kept result), never from its decision rules. A success is
                an answer too: one the truth does not allow (a request
                taken that differs from the run's) is not justified.
     Cleanup    a removal of what an expired or replaced run left:
                [expired, changed]: the run whose records went, and the
                runs whose observable facts it changed.
     Verdict    a judgment of a record: [record, cond, verdict, restarted]:
                cond is what the record was judged against (the request
                and the parent named, with its generation); restarted
                whether it was made after a restart, from what was
                recovered. The same record judged against another cond may
                rightly be judged otherwise.
     Reach      a replay reaching a call or child of its own run with the
                same request: [run, finished, kept, took, value, effects]:
                finished whether the call had a confirmed result there,
                kept that result (a value a model can tell apart from
                others' results), took what the replay got ("result",
                "none", "error"), value the result it got, effects how
                many effects the reach caused. *)
EXTENDS Naturals, FiniteSets

CONSTANT NoGen

Run(id, gen) == [id |-> id, gen |-> gen]

----------------------------------------------------------------------------
(* Membership (the parent-child relation). A child is of a parent run when
   it was made under it: its recorded parent is the parent's id, and its
   recorded parent generation is that run's. A child made before parent
   generations (NoGen recorded) is of whichever run of its parent's id is
   there: it is not guessed (ADR 0103). *)

ChildOf(s, p, current) ==
    /\ s.parent = p.id
    /\ \/ s.pgen = p.gen
       \/ s.pgen = NoGen /\ p = current

\* The children of parent run p (current: the run of p's id there now),
\* as the runs' own start records say.
Children(starts, p, current) == {s.run : s \in {x \in starts : ChildOf(x, p, current)}}

----------------------------------------------------------------------------
(* The properties. *)

\* Run identity: an operation changes only the run it was for.
Identity(acts) == \A a \in acts : a.applied = a.target

\* Parent-child consistency: for each live parent run, the children it sees
\* and the unfinished ones its finish waits for are its children by their
\* own records (finished: the runs that finished).
Consistent(live, seen, waits, starts, current, finished) ==
    \A p \in live :
        /\ seen[p] = Children(starts, p, current[p.id])
        /\ waits[p] = Children(starts, p, current[p.id]) \ finished

\* A refusal has no effect: what is observed is what the operations that
\* were not refused explain. A model keeps the shadow: its state with every
\* refused operation taken out of the history, the others applied in the
\* same order; obs and shadow are the observable parts of the two.
NoEffect(obs, shadow) == obs = shadow

\* Every answer is one the truth allows then: a success (a resubmission taken
\* though its request differs from the run's is not), a refusal or an error
\* (a finish refused for unsettled children with none is not; "driven
\* elsewhere" with a kept result and no other driver is not).
Answer(kind, reason) == [kind |-> kind, reason |-> reason]
Justified(responses) == \A r \in responses : Answer(r.kind, r.reason) \in r.allowed

\* Reuse of a confirmed result: a replay that reaches a call of its own run
\* with the same request, finished there, takes that result (the one kept,
\* not another) and causes no effect again.
Reused(reaches) ==
    \A r \in reaches : r.finished => (r.took = "result" /\ r.value = r.kept /\ r.effects = 0)

\* Cleanup is local: removing what an expired or replaced run left changes
\* no other run.
Local(cleanups) == \A x \in cleanups : x.changed \subseteq {x.expired}

\* A judgment of a record against the same conditions does not change across
\* a restart. Against other conditions (another request, another parent
\* named) it may rightly differ.
Stable(verdicts) ==
    \A v1, v2 \in verdicts :
        (v1.record = v2.record /\ v1.cond = v2.cond) => v1.verdict = v2.verdict

----------------------------------------------------------------------------
(* Progress (section 8): under the fairness a model states (drives, hand-
   offs, takes and expiries happen while they can), every run ends or
   waits for something only outside can give. *)

Ended == {"completed", "failed", "cancelled"}

\* The waits that justify a run not going on: a signal or an approval not
\* sent, an outcome unknown left for review (ADR 0035), a lane or engine
\* stopped for good (ADR 0093, 0091), recorded as such.
JustifiedWaits == {"signal", "approval", "review", "stopped"}

Settled(status, wait) == status \in Ended \/ wait \in JustifiedWaits

=============================================================================
