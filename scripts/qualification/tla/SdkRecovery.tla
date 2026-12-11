------------------------------ MODULE SdkRecovery ------------------------------
(* Recovery in the embedded SDK, wait mode, an unprotected action: the domain
   model behind issues #192 and #193 (ADR 0059, 0062, 0085).

   A tree Root -> Parent -> Child, and Child's action. Process p1 ran it: its
   root drive lease and the action's attempt 1, leased to p1, running in p1's
   handler. p1 stops; p2, under the same owner, takes over: p1's leases
   expire at once (Dead(p1)). Child workflows hold no drive lease: only the
   root does (ADR 0059, decision 1).

   Persisted (the store): status, the action's attempt and whether it is out,
   who it was dispatched to, its lease, the root's drive lease, the retry
   timer, and Parent's guard: a signal Parent's replay in p2 waits for.
   Local to p2 (lost with it): what its replays reached, a Child it drives on
   its own (the old rule), the expired leases a sweep read and has not acted
   on yet, and the attempt its handler runs.

   LeaseByAttempt: an outcome ends the action's lease only if the core applied
   it, or no attempt is out (the fix of #192). FALSE: every outcome ends it.
   WakeRoot: a lost step its parent's replay has not reached wakes the root's
   drive (the fix of #193). FALSE: it drives the step's direct parent, Child,
   on its own, whose replay then reaches the step. *)
EXTENDS Naturals

CONSTANTS MaxAttempt, MaxSweeps, LeaseByAttempt, WakeRoot

Runs == {"root", "parent", "child", "action"}
NoLease == [a |-> 0, by |-> "none"]
NoBatch == [root |-> FALSE, a |-> 0]

VARIABLES
    \* persisted
    status, attempt, out, sentTo, lease, rootLease, retry, due, guard,
    \* process-local
    alive1, started2, replay2, reachedAction2, alone2, batch2, sweeps2, handler2,
    \* history: the action resumed in p2 (a recovery applied, or an attempt
    \* given to p2's handler)
    resumed2,
    op

vars == <<status, attempt, out, sentTo, lease, rootLease, retry, due, guard,
          alive1, started2, replay2, reachedAction2, alone2, batch2, sweeps2, handler2, resumed2, op>>

Init ==
    /\ status = [r \in Runs |-> "running"]
    /\ attempt = 1 /\ out = TRUE /\ sentTo = "p1" /\ lease = [a |-> 1, by |-> "p1"]
    /\ rootLease = "p1" /\ retry = FALSE /\ due = FALSE /\ guard = "closed"
    /\ alive1 = TRUE /\ started2 = FALSE
    /\ replay2 = [w \in {"root", "parent", "child"} |-> FALSE]
    /\ reachedAction2 = FALSE /\ alone2 = "none" /\ batch2 = NoBatch /\ sweeps2 = 0 /\ handler2 = 0
    /\ resumed2 = FALSE
    /\ op = <<"init">>

Dead(p) == p = "p1" /\ ~alive1
Expired(by) == by # "none" /\ Dead(by)
\* A replay from the root reached Child: through Parent, whose guard let it.
FromRoot == replay2["root"] /\ replay2["parent"] /\ guard = "go" /\ replay2["child"]
EndsLease(applied, outAfter) == IF LeaseByAttempt THEN applied \/ ~outAfter ELSE TRUE

\* The unknown outcome of attempt a (the attempt a stopped process left),
\* retryable after the backoff. The core ignores it unless a is the attempt out.
RecoverVars(a) ==
    LET applied == out /\ attempt = a
        outAfter == out /\ ~applied
    IN /\ out' = outAfter
       /\ retry' = (retry \/ (applied /\ a < MaxAttempt))
       /\ status' = IF applied /\ a = MaxAttempt THEN [status EXCEPT !["action"] = "failed"] ELSE status
       /\ lease' = IF EndsLease(applied, outAfter) THEN NoLease ELSE lease
       /\ resumed2' = (resumed2 \/ applied)

\* A replay reaches the action: its expired lease, if any, is recovered
\* (resumeReached).
RecoverOnReach ==
    IF out /\ Expired(lease.by)
    THEN RecoverVars(lease.a)
    ELSE UNCHANGED <<out, retry, status, lease, resumed2>>

\* ---- environment: what the test does ----

Crash1 ==
    /\ alive1 /\ alive1' = FALSE
    /\ op' = <<"crash", "p1">>
    /\ UNCHANGED <<status, attempt, out, sentTo, lease, rootLease, retry, due, guard,
                   started2, replay2, reachedAction2, alone2, batch2, sweeps2, handler2, resumed2>>

Start2 ==
    /\ ~alive1 /\ ~started2 /\ started2' = TRUE
    /\ op' = <<"start", "p2">>
    /\ UNCHANGED <<status, attempt, out, sentTo, lease, rootLease, retry, due, guard,
                   alive1, replay2, reachedAction2, alone2, batch2, sweeps2, handler2, resumed2>>

\* A sweep of p2 reads the expired leases; it acts on them later (SweepApply).
SweepFind2 ==
    /\ started2 /\ batch2 = NoBatch /\ sweeps2 < MaxSweeps
    /\ Expired(rootLease) \/ Expired(lease.by)
    /\ batch2' = [root |-> Expired(rootLease), a |-> IF Expired(lease.by) THEN lease.a ELSE 0]
    /\ sweeps2' = sweeps2 + 1
    /\ op' = <<"sweep-find", "p2">>
    /\ UNCHANGED <<status, attempt, out, sentTo, lease, rootLease, retry, due, guard,
                   alive1, started2, replay2, reachedAction2, alone2, handler2, resumed2>>

\* It acts on what it read: the root's lost drive is taken up (its replay
\* starts); the action's lost attempt is recovered if a replay of p2 reached
\* the action, or else the rule wakes a drive.
SweepApply2 ==
    /\ batch2 # NoBatch
    /\ batch2' = NoBatch
    /\ LET a == batch2.a
           wakeRoot == a # 0 /\ ~reachedAction2 /\ WakeRoot
           takeRoot == batch2.root \/ wakeRoot
       IN /\ replay2' = IF takeRoot THEN [replay2 EXCEPT !["root"] = TRUE] ELSE replay2
          /\ rootLease' = IF takeRoot THEN "p2" ELSE rootLease
          /\ alone2' = IF a # 0 /\ ~reachedAction2 /\ ~WakeRoot /\ alone2 = "none" THEN "woken" ELSE alone2
          /\ IF a # 0 /\ reachedAction2 THEN RecoverVars(a) ELSE UNCHANGED <<out, retry, status, lease, resumed2>>
    /\ op' = <<"sweep-apply", "p2">>
    /\ UNCHANGED <<attempt, sentTo, due, guard, alive1, started2, reachedAction2, sweeps2, handler2>>

Guard(v) ==
    /\ guard = "closed" /\ guard' = v
    /\ op' = <<"guard", v>>
    /\ UNCHANGED <<status, attempt, out, sentTo, lease, rootLease, retry, due,
                   alive1, started2, replay2, reachedAction2, alone2, batch2, sweeps2, handler2, resumed2>>

\* The backoff of the pending retry passes.
Elapse ==
    /\ retry /\ ~due /\ due' = TRUE
    /\ op' = <<"elapse">>
    /\ UNCHANGED <<status, attempt, out, sentTo, lease, rootLease, retry, guard,
                   alive1, started2, replay2, reachedAction2, alone2, batch2, sweeps2, handler2, resumed2>>

\* p2's handler returns a success for the attempt it runs.
Complete2 ==
    /\ handler2 # 0
    /\ LET applied == out /\ attempt = handler2
           outAfter == out /\ ~applied
       IN /\ out' = outAfter
          /\ status' = IF applied THEN [status EXCEPT !["action"] = "done"] ELSE status
          /\ lease' = IF EndsLease(applied, outAfter) THEN NoLease ELSE lease
    /\ handler2' = 0
    /\ op' = <<"complete", "p2">>
    /\ UNCHANGED <<attempt, sentTo, rootLease, retry, due, guard,
                   alive1, started2, replay2, reachedAction2, alone2, batch2, sweeps2, resumed2>>

\* ---- runtime: what the implementation does ----

\* The root's replay in p2 reaches Parent, which waits for its guard.
RootReplay2 ==
    /\ replay2["root"] /\ ~replay2["parent"] /\ status["root"] = "running"
    /\ replay2' = [replay2 EXCEPT !["parent"] = TRUE]
    /\ op' = <<"replay", "parent">>
    /\ UNCHANGED <<status, attempt, out, sentTo, lease, rootLease, retry, due, guard,
                   alive1, started2, reachedAction2, alone2, batch2, sweeps2, handler2, resumed2>>

\* Parent's guard lets its replay go on: it reaches Child, whose replay
\* reaches the action.
ParentGoes2 ==
    /\ replay2["parent"] /\ guard = "go" /\ ~replay2["child"] /\ status["parent"] = "running"
    /\ replay2' = [replay2 EXCEPT !["child"] = TRUE]
    /\ reachedAction2' = TRUE
    /\ RecoverOnReach
    /\ op' = <<"replay", "child">>
    /\ UNCHANGED <<attempt, sentTo, rootLease, due, guard, alive1, started2, alone2, batch2, sweeps2, handler2>>

\* Parent's guard says no: Parent fails, which cancels Child and the action,
\* and the root fails.
ParentStops2 ==
    /\ replay2["parent"] /\ guard = "nogo" /\ status["parent"] = "running"
    /\ status' = [r \in Runs |-> IF r \in {"root", "parent"} THEN "failed"
                               ELSE IF status[r] = "running" THEN "cancelled" ELSE status[r]]
    /\ out' = FALSE /\ retry' = FALSE /\ lease' = NoLease
    /\ op' = <<"replay", "parent-stops">>
    /\ UNCHANGED <<attempt, sentTo, rootLease, due, guard, alive1, started2, replay2, reachedAction2,
                   alone2, batch2, sweeps2, handler2, resumed2>>

\* The old rule: Child, woken on its own, replays and reaches the action.
DriveChildAlone2 ==
    /\ alone2 = "woken" /\ status["child"] = "running"
    /\ alone2' = "reached"
    /\ reachedAction2' = TRUE
    /\ RecoverOnReach
    /\ op' = <<"drive", "child-alone">>
    /\ UNCHANGED <<attempt, sentTo, rootLease, due, guard, alive1, started2, replay2, batch2, sweeps2, handler2>>

\* The retry is due: the next attempt is dispatched in p2, leased to it.
Fire2 ==
    /\ started2 /\ retry /\ due /\ status["action"] = "running" /\ reachedAction2
    /\ attempt' = attempt + 1 /\ out' = TRUE /\ sentTo' = "p2"
    /\ lease' = [a |-> attempt + 1, by |-> "p2"]
    /\ retry' = FALSE /\ due' = FALSE
    /\ op' = <<"fire", "p2">>
    /\ UNCHANGED <<status, rootLease, guard, alive1, started2, replay2, reachedAction2, alone2, batch2,
                   sweeps2, handler2, resumed2>>

\* The attempt dispatched to p2 reaches its handler.
Deliver2 ==
    /\ out /\ sentTo = "p2" /\ handler2 = 0 /\ status["action"] = "running"
    /\ handler2' = attempt
    /\ resumed2' = TRUE
    /\ op' = <<"deliver", "p2">>
    /\ UNCHANGED <<status, attempt, out, sentTo, lease, rootLease, retry, due, guard,
                   alive1, started2, replay2, reachedAction2, alone2, batch2, sweeps2>>

Next ==
    \/ Crash1 \/ Start2 \/ SweepFind2 \/ SweepApply2 \/ Elapse \/ Complete2
    \/ Guard("go") \/ Guard("nogo")
    \/ RootReplay2 \/ ParentGoes2 \/ ParentStops2 \/ DriveChildAlone2 \/ Fire2 \/ Deliver2

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ attempt \in 1..MaxAttempt /\ lease.a \in 0..MaxAttempt /\ handler2 \in 0..MaxAttempt
    /\ lease.by \in {"none", "p1", "p2"} /\ sweeps2 \in 0..MaxSweeps

\* #192: a recovery of an attempt, however late, leaves the lease of the
\* attempt out: it is that attempt's, written by its dispatch.
LeaseOfAttemptOut == out => (lease.a = attempt /\ lease.by = sentTo)

\* #193: the action is resumed in p2 only once a replay from the root has
\* reached Child.
ResumeOnlyFromRoot == resumed2 => FromRoot

\* For the positive witness: violated once p2's handler has completed an
\* attempt.
NotCompleted == status["action"] # "done"
=============================================================================
