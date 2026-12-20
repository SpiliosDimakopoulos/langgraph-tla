---------------------------- MODULE PutWritesRace ----------------------------
(***************************************************************************)
(* Two tasks of one superstep call PregelLoop.put_writes at the same time  *)
(* (issue #8115). put_writes rebuilds checkpoint_pending_writes without    *)
(* the task's old writes (_loop.py L522-524) and then extends it (L543),   *)
(* with no lock. Each thread: read the list, assign the filtered copy,     *)
(* extend with its own write. UseLock puts one mutex around the three      *)
(* steps, the fix of PRs #8114, #9668 and #10219.                          *)
(***************************************************************************)
CONSTANTS UseLock

ASSUME UseLock \in BOOLEAN

Threads == {"a", "b"}

VARIABLES
    pending,    \* checkpoint_pending_writes, as the set of threads with a write in it
    pc,
    local,      \* per thread, the filtered copy it built
    lock        \* the holder, or "free"

vars == <<pending, pc, local, lock>>

TypeOK ==
    /\ pending \subseteq Threads
    /\ pc \in [Threads -> {"acquire", "read", "assign", "extend", "release", "done"}]
    /\ local \in [Threads -> SUBSET Threads]
    /\ lock \in Threads \cup {"free"}

Init ==
    /\ pending = {}
    /\ pc = [t \in Threads |-> IF UseLock THEN "acquire" ELSE "read"]
    /\ local = [t \in Threads |-> {}]
    /\ lock = "free"

Acquire(t) ==
    /\ pc[t] = "acquire"
    /\ lock = "free"
    /\ lock' = t
    /\ pc' = [pc EXCEPT ![t] = "read"]
    /\ UNCHANGED <<pending, local>>

\* the list comprehension over the current list (L522-524)
Read(t) ==
    /\ pc[t] = "read"
    /\ local' = [local EXCEPT ![t] = pending \ {t}]
    /\ pc' = [pc EXCEPT ![t] = "assign"]
    /\ UNCHANGED <<pending, lock>>

\* self.checkpoint_pending_writes = <the filtered copy>
Assign(t) ==
    /\ pc[t] = "assign"
    /\ pending' = local[t]
    /\ pc' = [pc EXCEPT ![t] = "extend"]
    /\ UNCHANGED <<local, lock>>

\* self.checkpoint_pending_writes.extend(...) (L543)
Extend(t) ==
    /\ pc[t] = "extend"
    /\ pending' = pending \cup {t}
    /\ pc' = [pc EXCEPT ![t] = IF UseLock THEN "release" ELSE "done"]
    /\ UNCHANGED <<local, lock>>

Release(t) ==
    /\ pc[t] = "release"
    /\ lock' = "free"
    /\ pc' = [pc EXCEPT ![t] = "done"]
    /\ UNCHANGED <<pending, local>>

Finished == \A t \in Threads : pc[t] = "done"

Next ==
    \/ \E t \in Threads :
          Acquire(t) \/ Read(t) \/ Assign(t) \/ Extend(t) \/ Release(t)
    \/ Finished /\ UNCHANGED vars

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

MutualExclusion ==
    UseLock => \A t \in Threads :
        pc[t] \in {"read", "assign", "extend", "release"} => lock = t

\* When both calls have returned, both writes are pending.
NoLostPendingWrite == Finished => pending = Threads

Terminates == <>Finished
=============================================================================
