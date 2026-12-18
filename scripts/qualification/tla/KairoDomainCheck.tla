-------------------------- MODULE KairoDomainCheck --------------------------
(* Checks of KairoDomain's definitions themselves: each property holds on a
   history that keeps it and fails on one that breaks it, the way each of
   the faults in docs/verification-model.ja.md (section 10) breaks it. A
   definition too loose to fail, or too strict to hold, is found here
   before any model relies on it. TLC checks the ASSUMEs; the spec is
   empty. *)
EXTENDS KairoDomain

P1 == Run("p", 1)
P2 == Run("p", 2)
C1 == Run("c", 1)
C2 == Run("c", 2)

\* Run identity: a result of another run of the id given back (faults 6,
\* 12), a parent's next run woken by an earlier run's child (fault 8).
ASSUME Identity({[op |-> "result", target |-> C1, applied |-> C1]})
ASSUME ~Identity({[op |-> "result", target |-> C1, applied |-> C2]})
ASSUME ~Identity({[op |-> "wake", target |-> P1, applied |-> P2]})

\* Membership: by the child's record, its parent run's generation; one
\* without a parent generation is of the run of its parent's id there.
SC1 == [run |-> C1, req |-> "a", parent |-> "p", pgen |-> 1, origin |-> "replay"]
SC2 == [run |-> C2, req |-> "a", parent |-> "p", pgen |-> 2, origin |-> "replay"]
SCL == [run |-> C1, req |-> "a", parent |-> "p", pgen |-> NoGen, origin |-> "replay"]
SR  == [run |-> C2, req |-> "a", parent |-> "", pgen |-> NoGen, origin |-> "outside"]
ASSUME Children({SC1, SC2}, P2, P2) = {C2}
ASSUME Children({SCL}, P2, P2) = {C1}
ASSUME Children({SCL}, P1, P2) = {}
ASSUME Children({SR}, P2, P2) = {}

\* Parent-child consistency: an earlier run's child among the next run's
\* (faults 5, 10), a new child missing (faults 4, 7, 9), a run without a
\* parent listed (fault 15), a finished child waited for (fault 11).
Live == {P2}
Cur == [i \in {"p"} |-> P2]
ASSUME Consistent(Live, [p \in Live |-> {C2}], [p \in Live |-> {C2}], {SC1, SC2}, Cur, {})
ASSUME ~Consistent(Live, [p \in Live |-> {C1, C2}], [p \in Live |-> {C2}], {SC1, SC2}, Cur, {})
ASSUME ~Consistent(Live, [p \in Live |-> {}], [p \in Live |-> {}], {SC2}, Cur, {})
ASSUME ~Consistent(Live, [p \in Live |-> {C2}], [p \in Live |-> {C2}], {SR}, Cur, {})
ASSUME ~Consistent(Live, [p \in Live |-> {C2}], [p \in Live |-> {C2}], {SC2}, Cur, {C2})

\* A refusal has no effect: a refused submission that woke the parked parent
\* (fault 13) leaves an observation the others do not explain.
ASSUME NoEffect([parent |-> "parked"], [parent |-> "parked"])
ASSUME ~NoEffect([parent |-> "ready"], [parent |-> "parked"])

\* Justified answers: "children unsettled" with none (fault 11), "driven
\* elsewhere" with a kept result and no other driver (fault 14), a lane's
\* refusal without the check (fault 1: the reason is not true).
ASSUME Justified({[op |-> "finish", kind |-> "refused", reason |-> "unsettled", truth |-> {"unsettled"}]})
ASSUME ~Justified({[op |-> "finish", kind |-> "refused", reason |-> "unsettled", truth |-> {}]})
ASSUME ~Justified({[op |-> "child", kind |-> "error", reason |-> "driven elsewhere", truth |-> {"finished"}]})
ASSUME Justified({[op |-> "child", kind |-> "ok", reason |-> "", truth |-> {}]})

\* Reuse: a finished child of its own run, reached, gives its result once
\* (fault 14).
ASSUME Reused({[run |-> C1, finished |-> TRUE, took |-> "result", effects |-> 0]})
ASSUME ~Reused({[run |-> C1, finished |-> TRUE, took |-> "error", effects |-> 0]})
ASSUME ~Reused({[run |-> C1, finished |-> TRUE, took |-> "result", effects |-> 1]})
ASSUME Reused({[run |-> C1, finished |-> FALSE, took |-> "none", effects |-> 1]})

\* Cleanup is local: an expired marker's cleanup that takes the new child
\* away (fault 7), a recovered tree's cleanup (fault 4).
ASSUME Local({[expired |-> C1, changed |-> {C1}]})
ASSUME ~Local({[expired |-> C1, changed |-> {C1, P2}]})

\* Stable across a restart: a marker judged one way before and another after
\* (fault 3).
ASSUME Stable({[record |-> "m", verdict |-> "unverifiable", restarted |-> FALSE],
               [record |-> "m", verdict |-> "unverifiable", restarted |-> TRUE]})
ASSUME ~Stable({[record |-> "m", verdict |-> "unverifiable", restarted |-> FALSE],
                [record |-> "m", verdict |-> "legacy", restarted |-> TRUE]})

\* Justified waits.
ASSUME Settled("completed", "none") /\ Settled("running", "approval") /\ ~Settled("running", "none")

VARIABLE x
Init == x = 0
Next == UNCHANGED x
=============================================================================
