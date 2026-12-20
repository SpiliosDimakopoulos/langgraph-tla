---------------------------- MODULE PutWritesRace ----------------------------
(***************************************************************************)
(* Two tasks of one superstep call PregelLoop.put_writes at the same time  *)
(* (issue #8115). put_writes rebuilds checkpoint_pending_writes without    *)
(* the task's old writes (_loop.py L522-524) and then extends it (L543),   *)
(* with no lock. Each thread: read the list, assign the filtered copy,     *)
(* extend with its own write.                                              *)
(***************************************************************************)
EXTENDS FiniteSets

CONSTANTS Variant   \* "Main" | "Lock"

Threads == {"a", "b"}

VARIABLES pending, pc, local

vars == <<pending, pc, local>>

Init ==
    /\ pending = {}
    /\ pc = [t \in Threads |-> "idle"]
    /\ local = [t \in Threads |-> {}]

\* list comprehension over the current list (L522-524)
Read(t) ==
    /\ Variant = "Main"
    /\ pc[t] = "idle"
    /\ local' = [local EXCEPT ![t] = pending \ {t}]
    /\ pc' = [pc EXCEPT ![t] = "assign"]
    /\ UNCHANGED pending

\* self.checkpoint_pending_writes = <the filtered copy>
Assign(t) ==
    /\ pc[t] = "assign"
    /\ pending' = local[t]
    /\ pc' = [pc EXCEPT ![t] = "extend"]
    /\ UNCHANGED local

\* self.checkpoint_pending_writes.extend(...) (L543)
Extend(t) ==
    /\ pc[t] = "extend"
    /\ pending' = pending \cup {t}
    /\ pc' = [pc EXCEPT ![t] = "done"]
    /\ UNCHANGED local

\* With a lock around put_writes the three steps are one.
Locked(t) ==
    /\ Variant = "Lock"
    /\ pc[t] = "idle"
    /\ pending' = (pending \ {t}) \cup {t}
    /\ pc' = [pc EXCEPT ![t] = "done"]
    /\ UNCHANGED local

Next == \E t \in Threads : Read(t) \/ Assign(t) \/ Extend(t) \/ Locked(t)

Spec == Init /\ [][Next]_vars

\* When both calls have returned, both writes are pending.
NoLostPendingWrite ==
    (\A t \in Threads : pc[t] = "done") => pending = Threads
=============================================================================
