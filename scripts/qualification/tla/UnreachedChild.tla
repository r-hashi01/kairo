---------------------------- MODULE UnreachedChild ----------------------------
(* Wait mode in the embedded SDK (ADR 0062, decision 1; issue #193). Three
   workflows: Root -> Parent -> Child, and Child's action. A process stopped
   while the action ran; the next process under its name takes up what it
   left (Sweep): the root's lost drive, whose replay starts and waits at the
   root's guard, and the action's lost lease. The action may be recovered
   only once the replay reaching it came from the root, through Parent and
   Child. A guard says whether a replay goes on to the next workflow
   (RootGoes, ParentGoes: the code changed); one that does not ends its
   workflow, which cancels what is below it.
   WakeRoot: recovering an action its parent's replay has not reached wakes
   the root's drive (the fix). FALSE: it drives the action's direct parent,
   Child, on its own, whose replay then reaches the action (the old rule). *)
EXTENDS Naturals

CONSTANTS RootGoes, ParentGoes, WakeRoot

Runs == {"root", "parent", "child", "action"}

VARIABLES
    rootGo, parentGo, \* what the guards will say
    waiting,  \* the workflows whose replay waits at their guard
    reached,  \* run -> a replay from the root reached it
    woken,    \* Child is to be driven on its own (the old rule)
    lost,     \* the action's lost attempt is not recovered yet
    retry,    \* its retry is pending (backoff)
    elapsed,  \* the backoff passed
    calls,    \* times the action's handler was called
    status,   \* run -> running | done | cancelled
    swept,
    op        \* the last operation, for the replay on each SDK

vars == <<rootGo, parentGo, waiting, reached, woken, lost, retry, elapsed, calls, status, swept, op>>

Init ==
    /\ rootGo \in RootGoes /\ parentGo \in ParentGoes
    /\ waiting = {} /\ reached = [r \in Runs |-> FALSE] /\ woken = FALSE
    /\ lost = TRUE /\ retry = FALSE /\ elapsed = FALSE /\ calls = 0
    /\ status = [r \in Runs |-> "running"] /\ swept = FALSE
    /\ op = <<"init", rootGo, parentGo>>

Below(w) == IF w = "root" THEN {"parent", "child", "action"}
            ELSE IF w = "parent" THEN {"child", "action"} ELSE {"action"}

\* A replay reaches the action: an attempt lost is recovered (retry).
ReachAction ==
    /\ reached' = [reached EXCEPT !["action"] = TRUE]
    /\ retry' = (retry \/ (lost /\ status["action"] = "running"))
    /\ lost' = FALSE

\* Environment: the next process starts and takes up what was lost.
Sweep ==
    /\ ~swept /\ swept' = TRUE
    /\ waiting' = {"root"}
    /\ woken' = ~WakeRoot   \* the action's parent replay has not reached it
    /\ op' = <<"sweep">>
    /\ UNCHANGED <<rootGo, parentGo, reached, lost, retry, elapsed, calls, status>>

\* Environment: the backoff of the pending retry passes.
Elapse ==
    /\ retry /\ ~elapsed /\ elapsed' = TRUE
    /\ op' = <<"elapse">>
    /\ UNCHANGED <<rootGo, parentGo, waiting, reached, woken, lost, retry, calls, status, swept>>

\* Environment: w's guard answers, and its replay goes on or w ends.
Answer(w) ==
    /\ w \in waiting
    /\ LET go == IF w = "root" THEN rootGo ELSE parentGo IN
       IF go /\ w = "root"
       THEN /\ waiting' = {"parent"}
            /\ reached' = [reached EXCEPT !["parent"] = TRUE]
            /\ UNCHANGED <<lost, retry, status>>
       ELSE IF go
       THEN /\ waiting' = {}
            \* Child's replay, from Parent's, reaches the action.
            /\ reached' = [reached EXCEPT !["child"] = TRUE, !["action"] = TRUE]
            /\ retry' = (retry \/ (lost /\ status["action"] = "running"))
            /\ lost' = FALSE
            /\ UNCHANGED status
       ELSE /\ waiting' = {}
            /\ status' = [r \in Runs |-> IF r = w THEN "done"
                                       ELSE IF r \in Below(w) /\ status[r] = "running" THEN "cancelled"
                                       ELSE status[r]]
            /\ UNCHANGED <<reached, lost, retry>>
    /\ op' = <<"answer", w>>
    /\ UNCHANGED <<rootGo, parentGo, woken, elapsed, calls, swept>>

\* Runtime: Child is driven on its own (the old rule) and reaches the action.
DriveChild ==
    /\ woken /\ status["child"] = "running"
    /\ woken' = FALSE
    /\ ReachAction
    /\ op' = <<"drive", "child">>
    /\ UNCHANGED <<rootGo, parentGo, waiting, elapsed, calls, status, swept>>

\* Runtime: the retry is due; the action's handler is called and succeeds.
Call ==
    /\ retry /\ elapsed /\ status["action"] = "running"
    /\ retry' = FALSE /\ elapsed' = FALSE
    /\ calls' = calls + 1
    /\ status' = [status EXCEPT !["action"] = "done"]
    /\ op' = <<"call">>
    /\ UNCHANGED <<rootGo, parentGo, waiting, reached, woken, lost, swept>>

Next == Sweep \/ Elapse \/ DriveChild \/ Call \/ \E w \in {"root", "parent"} : Answer(w)

Spec == Init /\ [][Next]_vars

\* The contract: the action is called only once a replay from the root has
\* reached it, through Parent and Child; and at most once.
ActionOnlyFromRoot == calls > 0 => (reached["parent"] /\ reached["child"])
AtMostOnce == calls <= 1
\* For the positive witness: violated once the action is called.
NoCall == calls = 0
=============================================================================
