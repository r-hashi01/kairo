----------------------------- MODULE SdkGeneration -----------------------------
(* Runs of one id in the embedded SDK, told apart by generation (ADR 0097):
   the domain model behind issue #204 and the two defects found in its
   review. Suspend mode, an unprotected action.

   Workflow W (id "w") calls action C (id "c", under W). Process A ran the
   earlier run, generation 1: its handler runs attempt 1 of C and goes on
   past the run's end, and A's drive of W waits at C (it waits for A to be
   idle), marked as reaching C for W's run 1. The run is cancelled and its
   tree removed (ADR 0054); B runs the id again (generation 2) under a
   version of W that A has not, so A cannot replay it. B may stop with C's
   step out; B's handler may complete it.

   What A still holds of run 1, late:
     late-outcome  its handler returns attempt 1's outcome;
     sweep A       its sweep finds C's step lease expired (B stopped) and
                   recovers it if a replay reached C;
     resume-drive  its drive of W goes on, of run 1, holding the drive
                   lease's token.

   Persisted: the rows of W and C (generation, status, C's attempt out and
   its parent's generation) and C's step lease. Process-local: A's handler,
   A's drive and its reach of C, B being up, B's handler.

   CheckGen: work carries its run's generation and applies to that run only
   (#204). FALSE: an outcome applies by (run id, act, attempt).
   ReachByGen: a reach of a child is of the parent run that reached it (the
   first defect). FALSE: of the child's id.
   ExistingGen: a drive of a run of the id makes no run if that run is gone,
   checked where it would make one (the second defect). FALSE: it makes the
   run, and finds the generation wrong only after. *)
EXTENDS Naturals

CONSTANTS CheckGen, ReachByGen, ExistingGen

None == 0
NoRow == [gen |-> None, status |-> "none"]
NoLease == [gen |-> None, a |-> 0, by |-> "none"]

VARIABLES
    \* persisted
    w, c, lease,
    \* process-local
    handlerA, driveA, reachA, upB, handlerB,
    \* environment: B has run the id again (once: two runs of the id here)
    submittedB,
    \* history: a row of a run other than 1 changed, or a run of the id made,
    \* by what A holds of run 1; C of run 2 went on in A without a replay of
    \* run 2 reaching it
    crossed, made, unreached,
    op

vars == <<w, c, lease, handlerA, driveA, reachA, upB, handlerB, submittedB, crossed, made, unreached, op>>

\* c: the call's row; attempt and out its step's.
CRow(g, s, a, o) == [gen |-> g, status |-> s, pgen |-> g, attempt |-> a, out |-> o]
NoC == [gen |-> None, status |-> "none", pgen |-> None, attempt |-> 0, out |-> FALSE]

Init ==
    /\ w = [gen |-> 1, status |-> "running"]
    /\ c = CRow(1, "running", 1, TRUE)
    /\ lease = [gen |-> 1, a |-> 1, by |-> "A"]
    /\ handlerA = 1 /\ driveA = "waiting" /\ reachA = {<<"c", 1>>}
    /\ upB = TRUE /\ handlerB = 0 /\ submittedB = FALSE
    /\ crossed = FALSE /\ made = FALSE /\ unreached = FALSE
    /\ op = <<"init">>

\* A change by what A holds of run 1 to a row now of another generation.
Crosses(rowGen) == rowGen # None /\ rowGen # 1

\* ---- environment: what the test does ----

\* The application cancels W (run 1): the tree ends, the step's lease with it.
Cancel ==
    /\ w.gen = 1 /\ w.status = "running"
    /\ w' = [w EXCEPT !.status = "cancelled"]
    /\ c' = [c EXCEPT !.status = "cancelled", !.out = FALSE]
    /\ lease' = NoLease
    /\ op' = <<"cancel">>
    /\ UNCHANGED <<submittedB, handlerA, driveA, reachA, upB, handlerB, crossed, made, unreached>>

\* Kept long enough, the finished tree is removed (ADR 0054).
Remove ==
    /\ w.gen # None /\ w.status \in {"cancelled", "done"}
    /\ w' = NoRow /\ c' = NoC /\ lease' = NoLease
    /\ op' = <<"remove">>
    /\ UNCHANGED <<submittedB, handlerA, driveA, reachA, upB, handlerB, crossed, made, unreached>>

\* B runs the id again: run 2, whose drive makes C and dispatches its step
\* to B's handler. Once: the model has two runs of the id.
Submit2 ==
    /\ w.gen = None /\ upB /\ handlerB = 0 /\ ~submittedB
    /\ submittedB' = TRUE
    /\ w' = [gen |-> 2, status |-> "running"]
    /\ c' = CRow(2, "running", 1, TRUE)
    /\ lease' = [gen |-> 2, a |-> 1, by |-> "B"]
    /\ handlerB' = 1
    /\ op' = <<"submit", "B">>
    /\ UNCHANGED <<handlerA, driveA, reachA, upB, crossed, made, unreached>>

\* B stops: its handler with it; C's step lease is left, to expire.
StopB ==
    /\ upB /\ upB' = FALSE /\ handlerB' = 0
    /\ op' = <<"stop", "B">>
    /\ UNCHANGED <<submittedB, w, c, lease, handlerA, driveA, reachA, crossed, made, unreached>>

\* A's handler of run 1 returns, late: attempt 1's outcome. Applied to run
\* 1's call, A's drive of run 1 goes on with it, and run 1 completes.
LateOutcome ==
    /\ handlerA = 1 /\ handlerA' = 0
    /\ LET applies == c.out /\ c.attempt = 1 /\ (~CheckGen \/ c.gen = 1)
           own == applies /\ c.gen = 1
       IN /\ c' = IF applies THEN [c EXCEPT !.status = "done", !.out = FALSE] ELSE c
          /\ lease' = IF applies THEN NoLease ELSE lease
          /\ crossed' = (crossed \/ (applies /\ Crosses(c.gen)))
          /\ w' = IF own /\ w.gen = 1 THEN [w EXCEPT !.status = "done"] ELSE w
          /\ driveA' = IF own THEN "done" ELSE driveA
          /\ reachA' = IF own THEN {} ELSE reachA
    /\ op' = <<"late-outcome", "A">>
    /\ UNCHANGED <<submittedB, handlerB, upB, made, unreached>>

\* A's sweep finds C's step lease expired (its process stopped) and
\* recovers it (an unknown outcome, retried later) only if a replay reached
\* C: of the run C was made under, or (the old rule) of C's id.
SweepA ==
    /\ lease.by = "B" /\ ~upB /\ c.out
    /\ LET reached == IF ReachByGen THEN <<"c", c.pgen>> \in reachA
                      ELSE \E g \in {1, 2} : <<"c", g>> \in reachA
       IN /\ reached
          /\ c' = [c EXCEPT !.out = FALSE]
          /\ lease' = NoLease
          /\ unreached' = (unreached \/ ~(<<"c", c.pgen>> \in reachA))
    /\ op' = <<"sweep", "A">>
    /\ UNCHANGED <<submittedB, w, handlerA, driveA, reachA, upB, handlerB, crossed, made>>

\* A's drive of W, of run 1, goes on (its wait for A's handler over; in the
\* Go replay, a drive of run 1 that begins again, with its token). It finds
\* W of run 1, or nothing more to do: W of another run is not its, and W
\* gone is made again only under the old rule. Its reach of C ends.
ResumeDriveA ==
    /\ driveA = "waiting" /\ handlerA = 0
    /\ driveA' = "done" /\ reachA' = {}
    /\ IF w.gen = None /\ ~ExistingGen
       THEN /\ w' = [gen |-> 3, status |-> "running"]
            /\ made' = TRUE
       ELSE UNCHANGED <<w, made>>
    /\ op' = <<"resume-drive", "A">>
    /\ UNCHANGED <<submittedB, c, lease, handlerA, upB, handlerB, crossed, unreached>>

\* B's handler completes C's attempt of run 2; W of run 2 completes.
CompleteB ==
    /\ handlerB = 1 /\ upB /\ c.gen = 2 /\ c.out /\ c.attempt = 1
    /\ c' = [c EXCEPT !.status = "done", !.out = FALSE]
    /\ w' = [w EXCEPT !.status = "done"]
    /\ lease' = NoLease /\ handlerB' = 0
    /\ op' = <<"complete", "B">>
    /\ UNCHANGED <<submittedB, handlerA, driveA, reachA, upB, crossed, made, unreached>>

Next ==
    \/ Cancel \/ Remove \/ Submit2 \/ StopB \/ LateOutcome \/ SweepA \/ ResumeDriveA \/ CompleteB

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ w.gen \in 0..3 /\ c.gen \in 0..2 /\ lease.gen \in 0..2
    /\ handlerA \in 0..1 /\ handlerB \in 0..1 /\ driveA \in {"waiting", "done"}
    /\ submittedB \in BOOLEAN

\* #204: what A holds of run 1 changes no row of another run of the id.
LateWorkChangesNoOtherRun == ~crossed

\* The first defect: C of run 2 goes on in A only once a replay of run 2
\* reached it.
AdvanceOnlyReached == ~unreached

\* The second defect: a drive of run 1 makes no run of the id.
NoRunMadeByAnEarlierDrive == ~made

GenerationsApart == LateWorkChangesNoOtherRun /\ AdvanceOnlyReached /\ NoRunMadeByAnEarlierDrive

\* For the positive witness: violated once run 2 completed.
NotCompleted == ~(w.gen = 2 /\ w.status = "done")
=============================================================================
