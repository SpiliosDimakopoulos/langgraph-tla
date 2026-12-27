------------------------- MODULE LangGraphCheckpoint -------------------------
(***************************************************************************)
(* One superstep of LangGraph's Pregel loop and what a restarted process   *)
(* sees afterwards, langgraph 1.3.5, durability="sync", the sync loop.     *)
(*                                                                         *)
(* The step runs a set of nodes at once. A node is one of three kinds:     *)
(*   Ok       runs a side effect and returns an output;                    *)
(*   Handled  raises and has an error_handler, which runs a side effect    *)
(*            and returns an output (the node a of issue #9002);           *)
(*   Flaky    raises the first time it runs and has no handler, then       *)
(*            behaves like Ok (the node b of #9002).                       *)
(*                                                                         *)
(* A write is abstracted to its persistence state, the checkpoint to       *)
(* whether the one after the step is durable. The background executor is   *)
(* the nondeterminism: a submitted write lands or fails at any later       *)
(* point. The code under test is chosen by four switches:                  *)
(*                                                                         *)
(*   CollectAll, DrainRaises        1.3.5 is FALSE, TRUE; PR #8055 on      *)
(*                                  1.3.5 is TRUE, TRUE; PR #8055 on its   *)
(*                                  June base is TRUE, FALSE               *)
(*   HandlerReapply                 PR #9034                               *)
(*   HandlerDrainRaises             the sync loop raising a failed marker  *)
(*                                  write as the async loop does           *)
(*                                                                         *)
(* Not here: more than one step, subgraphs, interrupts, Send, @task,       *)
(* retry policies, the async loop, the other durability modes.             *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS
    Ok, Handled, Flaky,     \* the nodes of the step, by kind
    CollectAll,             \* the save waits for every put_writes future
    DrainRaises,            \* that wait re-raises a failed write
    HandlerReapply,         \* a resumed handler task gets its saved writes
    HandlerDrainRaises,     \* a failed marker write is raised before the handler
    CrashOn,                \* the process may die once
    FailOn                  \* one put_writes call may fail

Nodes == Ok \cup Handled \cup Flaky

ASSUME /\ Ok \cap Handled = {} /\ Ok \cap Flaky = {} /\ Handled \cap Flaky = {}
       /\ Nodes # {}
ASSUME {CollectAll, DrainRaises, HandlerReapply, HandlerDrainRaises,
        CrashOn, FailOn} \subseteq BOOLEAN

\* The put_writes call of a node's task: the output of an Ok or Flaky node,
\* the ERROR and ERROR_SOURCE_NODE marker of a Handled one. A Flaky node's
\* ERROR write is left out: nothing reads it, the node runs again on resume.
Out(n) == <<n, "task">>
\* The put_writes call of the handler task of a Handled node.
HOut(n) == <<n, "handler">>
WriteIds == {Out(n) : n \in Nodes} \cup {HOut(n) : n \in Handled}

WriteStates == {"none", "submitted", "durable", "failed"}

VARIABLES
    status,     \* of the run: "running" | "stopping" | "saving" | "saved"
                \*   | "done" | "erred" | "down"
    ts,         \* per node, its task in this process:
                \*   "todo" | "ok" | "raised" | "resumed" | "handled"
    wr,         \* persistence of each put_writes call
    ckpt,       \* latest durable checkpoint: "input" (before the step) | "after"
    seen,       \* what the caller of the last invoke got: "none" | "node" | "write"
    runs,       \* per node, times its side effect ran
    hruns,      \* per Handled node, times its handler's side effect ran
    flaked,     \* Flaky nodes that have had their failure
    crashed, writeFailed    \* the fault budget, spent or not

vars == <<status, ts, wr, ckpt, seen, runs, hruns, flaked, crashed, writeFailed>>

TypeOK ==
    /\ status \in {"running", "stopping", "saving", "saved", "done", "erred", "down"}
    /\ ts \in [Nodes -> {"todo", "ok", "raised", "resumed", "handled"}]
    /\ wr \in [WriteIds -> WriteStates]
    /\ ckpt \in {"input", "after"}
    /\ seen \in {"none", "node", "write"}
    /\ runs \in [Nodes -> Nat]
    /\ hruns \in [Handled -> Nat]
    /\ flaked \subseteq Flaky
    /\ crashed \in BOOLEAN /\ writeFailed \in BOOLEAN

Init ==
    /\ status = "running"
    /\ ts = [n \in Nodes |-> "todo"]
    /\ wr = [x \in WriteIds |-> "none"]
    /\ ckpt = "input"
    /\ seen = "none"
    /\ runs = [n \in Nodes |-> 0]
    /\ hruns = [n \in Handled |-> 0]
    /\ flaked = {}
    /\ crashed = FALSE /\ writeFailed = FALSE

InFlight == \E x \in WriteIds : wr[x] = "submitted"
SomeFailed == \E x \in WriteIds : wr[x] = "failed"

---------------------------------------------------------------------------
(* Tasks                                                                   *)

\* The runner executes the task; commit() (_runner.py L588-628) calls
\* put_writes, which submits checkpointer.put_writes to the background
\* executor (_loop.py L544-572).
RunNode(n) ==
    /\ status = "running" /\ ts[n] = "todo"
    /\ n \in Ok \cup flaked
    /\ runs' = [runs EXCEPT ![n] = @ + 1]
    /\ wr' = [wr EXCEPT ![Out(n)] = "submitted"]
    /\ ts' = [ts EXCEPT ![n] = "ok"]
    /\ UNCHANGED <<status, ckpt, seen, hruns, flaked, crashed, writeFailed>>

NodeRaises(n) ==
    /\ status = "running" /\ ts[n] = "todo"
    /\ n \in Flaky \ flaked
    /\ flaked' = flaked \cup {n}
    /\ ts' = [ts EXCEPT ![n] = "raised"]
    /\ UNCHANGED <<status, wr, ckpt, seen, runs, hruns, crashed, writeFailed>>

\* commit() appends ERROR and ERROR_SOURCE_NODE (_runner.py L611-617) and
\* the put_writes future joins _error_handler_write_futs (_loop.py L580-583).
NodeFails(n) ==
    /\ status = "running" /\ ts[n] = "todo"
    /\ n \in Handled
    /\ wr' = [wr EXCEPT ![Out(n)] = "submitted"]
    /\ ts' = [ts EXCEPT ![n] = "raised"]
    /\ UNCHANGED <<status, ckpt, seen, runs, hruns, flaked, crashed, writeFailed>>

\* Two ways to a handler run.
\* "raised": the node failed in this process. schedule_error_handler
\*   (_loop.py L1845-1854) drains the marker futures with
\*   concurrent.futures.wait, which waits and does not re-raise, and the
\*   runner submits the handler task whatever writes it was handed back at
\*   L1876-1877 (_runner.py L316-334). With more than one task in the step
\*   commit() runs as a done callback of the task's future while the main
\*   thread, woken by the same future, may already be in
\*   schedule_error_handler: the list of marker futures is still empty and
\*   nothing is waited for (notes/handler_rerun_after_failed_marker.py).
\*   A lone task is committed inline first (_runner.py L211-240).
\* "resumed": the marker was loaded with the checkpoint. tick() prepares a
\*   fresh handler task (_loop.py L703-704, L890-955) and the runner takes
\*   the tasks that have no writes (main.py L3127).
HandlerRuns(n) ==
    /\ status = "running" /\ n \in Handled
    /\ \/ /\ ts[n] = "raised"
          /\ \/ wr[Out(n)] = "durable"
             \/ ~HandlerDrainRaises /\ wr[Out(n)] = "failed"
             \/ Nodes # {n} /\ wr[Out(n)] = "submitted"
       \/ /\ ts[n] = "resumed"
          /\ ~(HandlerReapply /\ wr[HOut(n)] = "durable")
    /\ hruns' = [hruns EXCEPT ![n] = @ + 1]
    \* put_writes replaces the task's saved writes only when the new call
    \* lands; the fate of a second call over a saved output is not tracked
    /\ wr' = [wr EXCEPT ![HOut(n)] = IF @ = "durable" THEN @ ELSE "submitted"]
    /\ ts' = [ts EXCEPT ![n] = "handled"]
    /\ UNCHANGED <<status, ckpt, seen, runs, flaked, crashed, writeFailed>>

HandlerSkipped(n) ==
    /\ status = "running" /\ n \in Handled
    /\ ts[n] = "resumed"
    /\ HandlerReapply /\ wr[HOut(n)] = "durable"
    /\ ts' = [ts EXCEPT ![n] = "handled"]
    /\ UNCHANGED <<status, wr, ckpt, seen, runs, hruns, flaked, crashed, writeFailed>>

\* An exception that leaves the loop is seen by the caller only after
\* BackgroundExecutor.__exit__ has waited for every write
\* (_executor.py L114-115), hence ~InFlight here and below.
HandlerRaises(n) ==
    /\ HandlerDrainRaises
    /\ status = "running" /\ n \in Handled
    /\ ts[n] = "raised" /\ wr[Out(n)] = "failed"
    /\ ~InFlight
    /\ status' = "erred"
    /\ seen' = "write"
    /\ UNCHANGED <<ts, wr, ckpt, runs, hruns, flaked, crashed, writeFailed>>

---------------------------------------------------------------------------
(* The background executor                                                 *)

WriteDurable(x) ==
    /\ wr[x] = "submitted"
    /\ wr' = [wr EXCEPT ![x] = "durable"]
    /\ UNCHANGED <<status, ts, ckpt, seen, runs, hruns, flaked, crashed, writeFailed>>

WriteFails(x) ==
    /\ FailOn /\ ~writeFailed
    /\ wr[x] = "submitted"
    /\ wr' = [wr EXCEPT ![x] = "failed"]
    /\ writeFailed' = TRUE
    /\ UNCHANGED <<status, ts, ckpt, seen, runs, hruns, flaked, crashed>>

---------------------------------------------------------------------------
(* The end of the step                                                     *)

\* An unhandled node error stops the step: the runner leaves its wait loop
\* (_runner.py L341-344, _should_stop_others L631-654), so tasks that have
\* not run and handlers not yet scheduled never do. A task that finishes
\* in its thread after the error was raised is that task's step taken first.
StepStops ==
    /\ status = "running"
    /\ \E n \in Flaky : ts[n] = "raised"
    /\ status' = "stopping"
    /\ UNCHANGED <<ts, wr, ckpt, seen, runs, hruns, flaked, crashed, writeFailed>>

\* The node error is already on its way when BackgroundExecutor.__exit__
\* looks at the write futures, and then it re-raises none of them
\* (_executor.py L118-127).
StepErrs ==
    /\ status = "stopping"
    /\ ~InFlight
    /\ status' = "erred"
    /\ seen' = "node"
    /\ UNCHANGED <<ts, wr, ckpt, runs, hruns, flaked, crashed, writeFailed>>

\* after_tick submits _put_checkpoint_after_previous (_loop.py L1441-1447).
PutBegin ==
    /\ status = "running"
    /\ \A n \in Nodes : ts[n] \in {"ok", "handled"}
    /\ status' = "saving"
    /\ UNCHANGED <<ts, wr, ckpt, seen, runs, hruns, flaked, crashed, writeFailed>>

\* The save task calls fut.result() on the futures it was handed
\* (_loop.py L1810-1811), then put. 1.3.5 hands it only the futures of
\* writes to a DeltaChannel (L573-576), none here. DrainRaises = FALSE is
\* my reading of the June base of PR #8055, which drained with
\* concurrent.futures.wait; that base was not run. The guard is the drain:
\* with CollectAll the two checkpoint properties below hold or fail by it,
\* and what TLC adds is the cost on the other properties.
PutDone ==
    /\ status = "saving"
    /\ CollectAll => ~InFlight /\ (DrainRaises => ~SomeFailed)
    /\ ckpt' = "after"
    /\ status' = "saved"
    /\ UNCHANGED <<ts, wr, seen, runs, hruns, flaked, crashed, writeFailed>>

\* The main thread gets the save's exception from
\* loop._put_checkpoint_fut.result() (main.py L3146-3147).
PutRaises ==
    /\ status = "saving"
    /\ CollectAll /\ DrainRaises
    /\ SomeFailed /\ ~InFlight
    /\ status' = "erred"
    /\ seen' = "write"
    /\ UNCHANGED <<ts, wr, ckpt, runs, hruns, flaked, crashed, writeFailed>>

\* The run returns through BackgroundExecutor.__exit__, which waits for
\* every write and, with no exception on its way, re-raises the first
\* failed one (_executor.py L114-127): a write error nobody waited for
\* reaches the caller here, after the checkpoint.
RunEnds ==
    /\ status = "saved"
    /\ ~InFlight
    /\ status' = "done"
    /\ seen' = IF SomeFailed THEN "write" ELSE "none"
    /\ UNCHANGED <<ts, wr, ckpt, runs, hruns, flaked, crashed, writeFailed>>

---------------------------------------------------------------------------
(* Crash and resume                                                        *)

\* The process dies. A write in flight is lost; one that landed just
\* before is the WriteDurable step taken first.
Crash ==
    /\ CrashOn /\ ~crashed
    /\ status \in {"running", "stopping", "saving", "saved"}
    /\ status' = "down"
    /\ wr' = [x \in WriteIds |-> IF wr[x] = "submitted" THEN "none" ELSE wr[x]]
    /\ crashed' = TRUE
    /\ UNCHANGED <<ts, ckpt, seen, runs, hruns, flaked, writeFailed>>

\* invoke(None, config) in a new process, or the caller's retry after an
\* error: the latest checkpoint and its pending writes are loaded. A task
\* whose output is saved gets it back and is not run
\* (_reapply_writes_to_succeeded_nodes, _loop.py L703, L875-887); a saved
\* marker sends the node to the resume path of its handler.
Resume ==
    /\ status \in {"down", "erred"}
    /\ status' = IF ckpt = "after" THEN "done" ELSE "running"
    /\ wr' = [x \in WriteIds |-> IF wr[x] = "durable" THEN "durable" ELSE "none"]
    /\ ts' = [n \in Nodes |->
                IF wr[Out(n)] # "durable" THEN "todo"
                ELSE IF n \in Handled THEN "resumed" ELSE "ok"]
    /\ seen' = "none"
    /\ UNCHANGED <<ckpt, runs, hruns, flaked, crashed, writeFailed>>

---------------------------------------------------------------------------
Finished == status = "done"

Next ==
    \/ \E n \in Nodes :
          RunNode(n) \/ NodeRaises(n) \/ NodeFails(n)
          \/ HandlerRuns(n) \/ HandlerSkipped(n) \/ HandlerRaises(n)
    \/ \E x \in WriteIds : WriteDurable(x) \/ WriteFails(x)
    \/ StepStops \/ StepErrs \/ PutBegin \/ PutDone \/ PutRaises \/ RunEnds
    \/ Crash \/ Resume
    \/ Finished /\ UNCHANGED vars

\* Weak fairness of Next only rules out stopping while a step is enabled; it
\* is not fairness for the process, the executor and the caller one by one.
\* Crash and WriteFails are never the only step enabled, so they stay optional.
Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

---------------------------------------------------------------------------
(* Properties                                                              *)

\* The checkpoint after the step is not put while a write of the step is
\* still in flight (put is one step here, call and landing together). The
\* invariant ckpt = "after" => ~InFlight says the same in this model: PutDone
\* leaves wr alone and nothing is submitted after it. Written as an action
\* property because the order is what the code should keep. Issue #8039.
PutWaitsForWrites ==
    [][ckpt' # ckpt => ~InFlight]_vars

\* The saver never holds the checkpoint after the step next to a write of
\* that step that failed.
NoCheckpointPastFailedWrite == ckpt = "after" => ~SomeFailed

\* When an invoke returns, a write that failed during it was raised.
WriteFailureReported ==
    status \in {"done", "erred"} /\ SomeFailed => seen = "write"

\* The naive property, for node side effects; only the "at most once" half
\* is stated. A crash between the side effect and its write breaks it for
\* every setting of the switches.
ExactlyOnce == \A n \in Nodes : runs[n] <= 1

\* A handler whose output is saved does not run again. Issue #9002.
HandlerNotRerun ==
    [][\A n \in Handled : hruns'[n] # hruns[n] => wr[HOut(n)] # "durable"]_vars

\* The handler runs only once the marker of its node is durable, which is
\* what the comment at _loop.py L1851 promises. HandlerRuns encodes what
\* each wait lets through, so this one is read off its guard.
HandlerWaitsForMarker ==
    [][\A n \in Handled : hruns'[n] # hruns[n] => wr[Out(n)] = "durable"]_vars

\* The step is saved in the end, with the caller retrying after an error
\* that left it unsaved: no setting of the switches leaves the run stuck
\* behind a wait. A run that saved the step and then raised a deferred
\* write error counts as ended.
Terminates == <>Finished
=============================================================================
