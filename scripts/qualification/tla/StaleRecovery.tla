---------------------------- MODULE StaleRecovery ----------------------------
(* One run with one unprotected step, in the embedded SDK (issue #192).
   Processes share a store; a step's lease is one row per step, written with
   its dispatch. A process that stops leaves its lease to expire; any live
   process may find it, more than once (the root's replay and the child's
   own recovery, in #192), and apply that attempt's unknown outcome later.
   The core ignores an outcome of an attempt that is not the one out.
   LeaseByAttempt: an outcome ends the step's lease only if the core applied
   it, or no attempt of the step is out (the fix, 45694c3). FALSE: every
   outcome ends it (v0.6.0). *)
EXTENDS Naturals

CONSTANTS Procs, MaxAttempt, LeaseByAttempt

None == "none"
NoLease == [a |-> 0, owner |-> None]

VARIABLES
    alive,    \* process -> it runs
    started,  \* the run was started
    attempt,  \* the core's current attempt of the step (0: none yet)
    out,      \* that attempt is out (dispatched, no outcome applied)
    retry,    \* the core's retry timer is pending
    done,     \* the run ended
    lease,    \* the store's lease row of the step
    runs,     \* process -> the attempt it runs (0: none)
    pending,  \* attempt -> recoveries of it found and not yet applied
    op        \* the last operation, for the Go replay

vars == <<alive, started, attempt, out, retry, done, lease, runs, pending, op>>
Attempts == 1..MaxAttempt

Init ==
    /\ alive = [p \in Procs |-> TRUE]
    /\ started = FALSE /\ attempt = 0 /\ out = FALSE /\ retry = FALSE /\ done = FALSE
    /\ lease = NoLease
    /\ runs = [p \in Procs |-> 0]
    /\ pending = [a \in Attempts |-> 0]
    /\ op = <<"init">>

\* Whether an outcome (applied or not) ends the step's lease.
EndsLease(applied, outAfter) == IF LeaseByAttempt THEN applied \/ ~outAfter ELSE TRUE

Start(p) ==
    /\ ~started /\ alive[p]
    /\ started' = TRUE /\ attempt' = 1 /\ out' = TRUE
    /\ lease' = [a |-> 1, owner |-> p]
    /\ runs' = [runs EXCEPT ![p] = 1]
    /\ op' = <<"start", p>>
    /\ UNCHANGED <<alive, retry, done, pending>>

\* A process stops; one stays.
Crash(p) ==
    /\ alive[p] /\ \E q \in Procs \ {p} : alive[q]
    /\ alive' = [alive EXCEPT ![p] = FALSE]
    /\ runs' = [runs EXCEPT ![p] = 0]
    /\ op' = <<"crash", p>>
    /\ UNCHANGED <<started, attempt, out, retry, done, lease, pending>>

\* A live process finds the lease of a stopped one (expired).
Observe(q) ==
    /\ alive[q] /\ lease.a # 0 /\ ~alive[lease.owner]
    /\ pending[lease.a] < 2
    /\ pending' = [pending EXCEPT ![lease.a] = @ + 1]
    /\ op' = <<"observe", q>>
    /\ UNCHANGED <<alive, started, attempt, out, retry, done, lease, runs>>

\* It applies that attempt's unknown outcome: retryable, after the backoff.
Recover(q, a) ==
    /\ alive[q] /\ pending[a] > 0
    /\ LET applied == out /\ attempt = a
           outAfter == out /\ ~applied
       IN /\ out' = outAfter
          /\ retry' = (retry \/ (applied /\ a < MaxAttempt))
          /\ done' = (done \/ (applied /\ a = MaxAttempt))
          /\ lease' = IF EndsLease(applied, outAfter) THEN NoLease ELSE lease
    /\ pending' = [pending EXCEPT ![a] = @ - 1]
    /\ op' = <<"recover", q, a>>
    /\ UNCHANGED <<alive, started, attempt, runs>>

\* The retry timer fires in a live process, which runs the next attempt.
Fire(p) ==
    /\ alive[p] /\ retry /\ ~done /\ attempt < MaxAttempt
    /\ retry' = FALSE /\ attempt' = attempt + 1 /\ out' = TRUE
    /\ lease' = [a |-> attempt + 1, owner |-> p]
    /\ runs' = [runs EXCEPT ![p] = attempt + 1]
    /\ op' = <<"fire", p>>
    /\ UNCHANGED <<alive, started, done, pending>>

\* A process finishes the attempt it runs: its outcome, a success.
Complete(p) ==
    /\ alive[p] /\ runs[p] # 0
    /\ LET a == runs[p]
           applied == out /\ attempt = a
           outAfter == out /\ ~applied
       IN /\ out' = outAfter
          /\ done' = (done \/ applied)
          /\ lease' = IF EndsLease(applied, outAfter) THEN NoLease ELSE lease
          /\ op' = <<"complete", p, a>>
    /\ runs' = [runs EXCEPT ![p] = 0]
    /\ UNCHANGED <<alive, started, attempt, retry, pending>>

Next ==
    \/ \E p \in Procs : Start(p) \/ Crash(p) \/ Observe(p) \/ Fire(p) \/ Complete(p)
    \/ \E q \in Procs, a \in Attempts : Recover(q, a)

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ attempt \in 0..MaxAttempt
    /\ lease.a \in 0..MaxAttempt /\ lease.owner \in Procs \cup {None}
    /\ \A a \in Attempts : pending[a] \in 0..2

\* A stale recovery leaves the current attempt's lease: an attempt out has
\* its lease, so a recovery can take it up if its process stops.
StaleRecoveryKeepsCurrentLease == out => lease.a = attempt
=============================================================================
