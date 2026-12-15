------------------------- MODULE SdkLeaseNonInterference -------------------------
(* A process that cannot drive a run must not keep a process that can from
   driving it (ADR 0100). A run is driven by whoever holds its drive lease;
   an expired lease is taken over by a process's sweep.

   Run W follows a call-id rule only some SDKs have (version-less, started
   by TypeScript: the old TypeScript rule). Its drive lease is held by a
   process that stopped, and expires. Two processes sweep the store:

     Refuser  an SDK without W's rule (Go, Python): it refuses to drive W;
     Driver   an SDK with it (TypeScript): it takes the expired lease and
              drives W to its end.

   Time passes in steps: a lease runs out (Expire). What the refuser does
   with W's expired lease when it sweeps is the rule (Refusal):

     "leave"     it writes nothing; to keep its own sweeps from spinning on
                 W, it remembers W in its own memory (ADR 0100 as decided);
     "postpone"  it hands the lease over to no one until a lease period on
                 (Go's HandOver as first written: owner none, a new expiry).

   Progress: W is driven to its end by the driver. With fairness on every
   process's sweep and on time, "leave" lets the driver take the lease; with
   "postpone", the refuser can push the expiry on each time, before the
   driver's sweep sees it expired.

   Safety too: the refuser never drives W, and never holds W's lease. *)
EXTENDS Naturals

CONSTANT Refusal

VARIABLES lease, done, remembered

vars == <<lease, done, remembered>>

\* lease: who holds W's drive lease ("stopped": the process that stopped,
\* "driver", "none": handed over to no one) and whether it has expired.
Init ==
    /\ lease = [holder |-> "stopped", expired |-> FALSE]
    /\ done = FALSE
    /\ remembered = FALSE

\* Time passes: a lease held by no live drive runs out.
Expire ==
    /\ ~lease.expired /\ lease.holder # "driver"
    /\ lease' = [lease EXCEPT !.expired = TRUE]
    /\ UNCHANGED <<done, remembered>>

\* The refuser's sweep finds W's expired lease.
RefuserSweep ==
    /\ lease.expired /\ ~done
    /\ \/ Refusal = "leave" /\ ~remembered
          /\ remembered' = TRUE
          /\ UNCHANGED <<lease, done>>
       \/ Refusal = "postpone"
          /\ lease' = [holder |-> "none", expired |-> FALSE]
          /\ UNCHANGED <<done, remembered>>

\* The driver's sweep takes an expired lease, and drives W to its end.
DriverSweep ==
    /\ lease.expired /\ ~done
    /\ lease' = [holder |-> "driver", expired |-> FALSE]
    /\ UNCHANGED <<done, remembered>>

Finish ==
    /\ lease.holder = "driver" /\ ~done
    /\ done' = TRUE
    /\ UNCHANGED <<lease, remembered>>

Next == Expire \/ RefuserSweep \/ DriverSweep \/ Finish

\* Every process sweeps again and again, time passes, a drive held goes on:
\* weak fairness on each.
Spec == Init /\ [][Next]_vars
        /\ WF_vars(Expire) /\ WF_vars(RefuserSweep) /\ WF_vars(DriverSweep) /\ WF_vars(Finish)

\* The refuser never takes W's lease (and so never drives it).
RefuserNeverHolds == lease.holder \in {"stopped", "driver", "none"}

\* The driver drives W to its end.
DriverFinishes == <>done
=============================================================================
