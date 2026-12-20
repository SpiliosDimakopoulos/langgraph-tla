------------------------- MODULE LangGraphCheckpoint -------------------------
(***************************************************************************)
(* One superstep of LangGraph's Pregel loop and what a restarted process   *)
(* sees afterwards, langgraph 1.3.5 (pregel/_loop.py), durability="sync".  *)
(*                                                                         *)
(* Two independent axes, chosen by Axis:                                   *)
(*   "node"    a node with a side effect, its put_writes and the save of   *)
(*             the next checkpoint (issue #8039, PR #8055).                *)
(*   "handler" a node that fails into an error handler while a sibling     *)
(*             fails too, then a resume (issue #9002, PR #9034), and the   *)
(*             durability of the error marker the handler waits for.       *)
(*                                                                         *)
(* Writes and checkpoints are abstracted to their persistence state; the   *)
(* background executor is modelled as writes that become durable or fail   *)
(* at any later point. Nothing here models subgraphs, Send, @task or the   *)
(* async loop.                                                             *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS
    Axis,       \* "node" | "handler"
    Variant,    \* "Main" | "AppendAllFutures" | "OldBase8055" | "Fix9034" | "HandlerRaise"
    CrashOn,    \* the process may die once
    FailOn      \* one put_writes call may fail

ASSUME Axis \in {"node", "handler"}
ASSUME Variant \in {"Main", "AppendAllFutures", "OldBase8055", "Fix9034", "HandlerRaise"}
ASSUME CrashOn \in BOOLEAN /\ FailOn \in BOOLEAN

WriteStates == {"none", "submitted", "durable", "failed"}

VARIABLES
    \* node axis
    phase,      \* "off" | "start" | "ran" | "saving" | "done" | "erred" | "down"
    effects,    \* times the node's side effect ran
    w,          \* persistence of the node's write
    ckpt,       \* durable checkpoint: "input" (before the node) | "after"
    attempted,  \* a save of the checkpoint after the node has begun
    reexec,     \* history: the node ran after such a save had begun
    \* handler axis
    hphase,     \* "off" | "start" | "afail" | "handled" | "erred" | "done"
    m,          \* persistence of the ERROR / ERROR_SOURCE_NODE marker write
    hEff,       \* times the handler's side effect ran
    hw,         \* persistence of the handler's own write
    hTwice,     \* history: handler ran although its earlier write was durable
    hNoMarker,  \* history: handler ran although the marker write had failed
    bFails,     \* the sibling's transient failure has happened
    \* faults
    crashes, fails

nodeVars == <<phase, effects, w, ckpt, attempted, reexec>>
handlerVars == <<hphase, m, hEff, hw, hTwice, hNoMarker, bFails>>
vars == <<nodeVars, handlerVars, crashes, fails>>

TypeOK ==
    /\ w \in WriteStates /\ m \in WriteStates /\ hw \in WriteStates
    /\ ckpt \in {"input", "after"}
    /\ effects \in Nat /\ hEff \in Nat

Init ==
    /\ phase = IF Axis = "node" THEN "start" ELSE "off"
    /\ effects = 0 /\ w = "none" /\ ckpt = "input"
    /\ attempted = FALSE /\ reexec = FALSE
    /\ hphase = IF Axis = "handler" THEN "start" ELSE "off"
    /\ m = "none" /\ hEff = 0 /\ hw = "none"
    /\ hTwice = FALSE /\ hNoMarker = FALSE /\ bFails = 0
    /\ crashes = 0 /\ fails = 0

---------------------------------------------------------------------------
(* Node axis                                                               *)

\* The runner executes the task; on success commit() calls put_writes, which
\* submits checkpointer.put_writes to the background executor (L544-572).
RunNode ==
    /\ phase = "start"
    /\ effects' = effects + 1
    /\ w' = "submitted"
    /\ phase' = "ran"
    /\ reexec' = (reexec \/ attempted)
    /\ UNCHANGED <<ckpt, attempted, handlerVars, crashes, fails>>

PutWritesDurable ==
    /\ w = "submitted"
    /\ w' = "durable"
    /\ UNCHANGED <<phase, effects, ckpt, attempted, reexec, handlerVars, crashes, fails>>

PutWritesFail ==
    /\ FailOn /\ fails = 0
    /\ w = "submitted"
    /\ w' = "failed"
    /\ fails' = fails + 1
    /\ UNCHANGED <<phase, effects, ckpt, attempted, reexec, handlerVars, crashes>>

\* What _put_checkpoint_after_previous waits for before it calls put.
\* Main: only futures of writes to a DeltaChannel are collected (L573-576,
\*   L1441) and awaited (L1810-1811); an ordinary write is not waited for.
\* AppendAllFutures: every put_writes future is collected; fut.result()
\*   (L1811) re-raises a failure, see PutRaises.
\* OldBase8055: PR #8055 on its June base, which drained the collected
\*   futures with concurrent.futures.wait: waits, but does not re-raise.
SaveMayBegin ==
    CASE Variant = "AppendAllFutures" -> w = "durable"
      [] Variant = "OldBase8055"      -> w \in {"durable", "failed"}
      [] OTHER                        -> TRUE

PutBegin ==
    /\ phase = "ran"
    /\ SaveMayBegin
    /\ phase' = "saving"
    /\ attempted' = TRUE
    /\ UNCHANGED <<effects, w, ckpt, reexec, handlerVars, crashes, fails>>

PutRaises ==
    /\ Variant = "AppendAllFutures"
    /\ phase = "ran" /\ w = "failed"
    /\ phase' = "erred"
    /\ UNCHANGED <<effects, w, ckpt, attempted, reexec, handlerVars, crashes, fails>>

PutDone ==
    /\ phase = "saving"
    /\ ckpt' = "after"
    /\ phase' = "done"
    /\ UNCHANGED <<effects, w, attempted, reexec, handlerVars, crashes, fails>>

\* The process dies. A write still in flight is lost; a save that had begun
\* but not finished leaves the previous checkpoint as the latest one.
Crash ==
    /\ CrashOn /\ crashes = 0
    /\ phase \in {"start", "ran", "saving"}
    /\ phase' = "down"
    /\ w' = IF w = "submitted" THEN "none" ELSE w
    /\ crashes' = crashes + 1
    /\ UNCHANGED <<effects, ckpt, attempted, reexec, handlerVars, fails>>

\* invoke(None, config) on a new process, or the caller's retry after an
\* error: load the latest checkpoint and its pending writes; a task whose
\* writes are saved is not run again (_reapply_writes_to_succeeded_nodes).
Resume ==
    /\ phase \in {"down", "erred"}
    /\ phase' = CASE ckpt = "after" -> "done"
                  [] w = "durable"  -> "ran"
                  [] OTHER          -> "start"
    /\ w' = IF w = "durable" THEN w ELSE "none"
    /\ UNCHANGED <<effects, ckpt, attempted, reexec, handlerVars, crashes, fails>>

NodeNext ==
    RunNode \/ PutWritesDurable \/ PutWritesFail \/ PutBegin \/ PutRaises
    \/ PutDone \/ Crash \/ Resume

---------------------------------------------------------------------------
(* Handler axis (graph of issue #9002: a fails into handler h, b fails)    *)

\* a raises; commit() appends ERROR and ERROR_SOURCE_NODE and put_writes
\* submits them; the future joins _error_handler_write_futs (L580-583).
NodeFails ==
    /\ hphase = "start"
    /\ hphase' = "afail"
    /\ m' = "submitted"
    /\ UNCHANGED <<nodeVars, hEff, hw, hTwice, hNoMarker, bFails, crashes, fails>>

MarkerDurable ==
    /\ m = "submitted"
    /\ m' = "durable"
    /\ UNCHANGED <<nodeVars, hphase, hEff, hw, hTwice, hNoMarker, bFails, crashes, fails>>

MarkerFail ==
    /\ FailOn /\ fails = 0
    /\ m = "submitted"
    /\ m' = "failed"
    /\ fails' = fails + 1
    /\ UNCHANGED <<nodeVars, hphase, hEff, hw, hTwice, hNoMarker, bFails, crashes>>

\* schedule_error_handler (L1845-1854): "ensure error + ERROR_SOURCE_NODE
\* writes are durable before handler runs" with concurrent.futures.wait,
\* which waits but does not re-raise. HandlerRaise: the failure is raised.
HandlerMayRun ==
    IF Variant = "HandlerRaise" THEN m = "durable" ELSE m \in {"durable", "failed"}

HandlerRaises ==
    /\ Variant = "HandlerRaise"
    /\ hphase = "afail" /\ m = "failed"
    /\ hphase' = "erred"
    /\ UNCHANGED <<nodeVars, m, hEff, hw, hTwice, hNoMarker, bFails, crashes, fails>>

HandlerRuns ==
    /\ hphase = "afail"
    /\ HandlerMayRun
    /\ hEff' = hEff + 1
    /\ hTwice' = (hTwice \/ hw = "durable")
    /\ hNoMarker' = (hNoMarker \/ m = "failed")
    /\ hw' = IF hw = "durable" THEN hw ELSE "submitted"
    /\ hphase' = "handled"
    /\ UNCHANGED <<nodeVars, m, bFails, crashes, fails>>

HandlerWriteDurable ==
    /\ hw = "submitted"
    /\ hw' = "durable"
    /\ UNCHANGED <<nodeVars, hphase, m, hEff, hTwice, hNoMarker, bFails, crashes, fails>>

\* b raises once; the step ends with an error after the background
\* executor has finished every write.
SiblingFails ==
    /\ hphase = "handled" /\ bFails = 0
    /\ m # "submitted" /\ hw # "submitted"
    /\ hphase' = "erred"
    /\ bFails' = 1
    /\ UNCHANGED <<nodeVars, m, hEff, hw, hTwice, hNoMarker, crashes, fails>>

StepSaved ==
    /\ hphase = "handled" /\ bFails = 1
    /\ hw # "submitted"
    /\ hphase' = "done"
    /\ UNCHANGED <<nodeVars, m, hEff, hw, hTwice, hNoMarker, bFails, crashes, fails>>

\* Resume after the error. With the marker saved, a is not run again and
\* _resume_error_handlers_if_applicable (L890-955) prepares a fresh handler
\* task. Main never gives it its saved writes, so it runs again; Fix9034
\* reapplies them. Without the marker, a itself runs again.
HResume ==
    /\ hphase = "erred"
    /\ hphase' = CASE m = "durable" /\ Variant = "Fix9034" /\ hw = "durable" -> "done"
                   [] m = "durable" -> "afail"
                   [] OTHER -> "start"
    /\ m' = IF m = "durable" THEN m ELSE "none"
    /\ UNCHANGED <<nodeVars, hEff, hw, hTwice, hNoMarker, bFails, crashes, fails>>

HandlerNext ==
    NodeFails \/ MarkerDurable \/ MarkerFail \/ HandlerRaises \/ HandlerRuns
    \/ HandlerWriteDurable \/ SiblingFails \/ StepSaved \/ HResume

---------------------------------------------------------------------------
Next == NodeNext \/ HandlerNext

Spec == Init /\ [][Next]_vars

\* Keeps the model finite even if a fault switch is misread.
Bounded == effects <= 2 /\ hEff <= 2 /\ crashes <= 1 /\ fails <= 1

---------------------------------------------------------------------------
(* Properties                                                              *)

\* Once the save of the checkpoint after the node has begun, the node's
\* write is durable, so no restart runs the node again.
NoReexecAfterCheckpointAttempt == ~reexec

\* A checkpoint after the node is never saved while the node's write failed.
\* (In 1.3.5 the failure is raised when the run ends, after that save.)
NoCheckpointAfterFailedWrite == ~(ckpt = "after" /\ w = "failed")

\* The naive property: the side effect runs once. A crash after the side
\* effect and before its write is durable breaks it in every variant; that
\* is at-least-once execution, not a bug of any variant.
ExactlyOnceSideEffect == effects <= 1

\* A handler whose write is already saved is not run again.
HandlerAtMostOnce == ~hTwice

\* The handler runs only once the marker it waits for is durable.
NoHandlerAfterFailedMarker == ~hNoMarker
=============================================================================
