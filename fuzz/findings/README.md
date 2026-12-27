# Findings

langgraph 1.3.5, langgraph-checkpoint 4.4.1, langgraph-checkpoint-sqlite 3.2.0; same output on
langgraph 1.3.6 with langgraph-checkpoint 4.4.2. Each script needs
only langgraph and prints what the `.txt` next to it holds (`tests/test_fuzz.py` checks it). All
five gave identical output in 20 of 20 runs. Line numbers are in `site-packages/langgraph/pregel/`.

| id | what | trigger | reproduces | novelty | severity |
|---|---|---|---|---|---|
| 01 | `get_state().next == ()` on a thread that still has nodes to run | failed or crashed `put`, any graph | 20/20, all 4 variants | filed #10248 | medium |
| 02 | write error raised only after the thread completed and was saved | failed `put_writes`, sequence, `sync` | 20/20, InMemorySaver, sync and async | probably known (#8039 family) | low-medium |
| 03 | write error never reaches the caller when a later node raises | failed `put_writes` + raise-once node | 20/20, all 4 variants | filed #10249 | low |
| 04 | `invoke` runs the handler after a failed marker write, `ainvoke` raises first | `error_handler` | 20/20, both savers | known #10246 | medium |
| 05 | handler runs twice after a crash | `error_handler` | 20/20, both savers | known #9002 (#9034) | medium |

## 01 next empty on an unfinished thread
- Differs: after a `put` fails for the checkpoint that follows a step, `get_state()` shows
  `next=()` and `values` with that step's output applied, while `tasks` is non-empty and
  `invoke(None)` runs the remaining nodes. Same in InMemorySaver and sqlite, sync and async.
- Trigger: none of the optional features; a 2-node sequence is enough (`fail`, `crash` or
  `ack_lost` on `put`). Found by my own wrong completion test (`not snapshot.next`).
- Source: `main.py` L1373 and L1499, `next = tuple(t.name for t in next_tasks.values() if not
  t.writes)`: the saved checkpoint is one step behind, all its tasks have saved writes, and the
  tasks of the following step are never prepared.
- Severity: code that decides "finished" by `not state.next` (the documented idiom) never
  resumes the thread; the remaining nodes silently never run.
- Novelty: filed as #10248; no earlier issue found (queries: `get_state next empty`, `get_state next pending writes`,
  `StateSnapshot next`, `next empty checkpoint failed`, `next is empty resume`,
  `state.next empty not finished`). #6956/#6958/#6960 are the interrupt variant of the same line.

## 02 write error raised after the thread completed
- Differs: with `durability="sync"`, saving node a's writes fails; b and c still run, every
  checkpoint is saved, and `invoke`/`ainvoke` then raise the OSError. The thread is complete.
- Trigger: plain sequence, `fail` on `put_writes`.
- Source: `main.py` L3145-3147 waits only for `_put_checkpoint_fut`; write futures are checked
  at executor exit, `_executor.py` L118-127.
- Severity: the caller sees a failed run whose state is complete; retrying with the input runs
  every node again. No state is lost (the next checkpoint carries the write).
- Novelty: probably known. #8039 covers the unenforced order of `put_writes` and `put` under
  `sync`; this is its no-crash face. Queries: `put_writes failure`, `durability sync put_writes
  failure`, `invoke raises thread completed`.

## 03 write error dropped by a later node error
- Differs: same failed write as 02, then node c raises two steps later. The caller gets only
  the ValueError; the OSError is not raised on that call or on the resume.
- Trigger: raise-once node (`flaky`) plus `fail` on `put_writes`; `sync` and `async`.
- Source: `_executor.py` L117-118, "if there's already an exception being raised, don't raise
  another one".
- Severity: low. No state is lost in this shape; an operator never learns the store failed.
- Novelty: filed as #10249; no earlier issue found (queries: `put_writes swallowed`, `put_writes exception lost`,
  `checkpoint write error masked`, `checkpointer exception swallowed`, `write error never
  raised`). The same-step case is
  `tests/test_candidate_dropped_write_error.py`; this shows it does not need the same step.

## 04 handler after a failed marker write, sync vs async
- Differs: `invoke` runs the handler, completes the thread, then raises; `ainvoke` raises before
  the handler and the node runs again on resume.
- Trigger: `error_handler`, `fail` on the `__error_source_node__` write, `sync`.
- Source: `_loop.py` L1845-1879 vs L2107-2141 (`schedule_error_handler`), L248 and L578-583
  (`_error_handler_write_futs`).
- Severity: same code, different recovery depending on the entry point.
- Novelty: known #10246 (filed 2026-12-20).

## 05 handler runs twice after a crash
- Differs: handler side effect count 2 after crash + resume, in `sync` and `async`.
- Trigger: `error_handler`, `crash` on the handler's own `put_writes`.
- Source: `_loop.py` L890-955 (`_resume_error_handlers_if_applicable`).
- Severity: a handler that sends or charges does it twice.
- Novelty: known #9002, fix proposed in #9034.

## Dropped: my own wrong expectations
- "A node whose writes were saved must not run again": first version counted writes whose
  checkpoint was never stored (a failed `put` breaks the chain of later puts, so later writes
  hang off checkpoints that do not exist). Re-running those nodes is at-least-once, as documented.
  The oracle now needs both the write and its checkpoint in the store.
- Two chained `Send` hops gave duplicate tokens; the "rerun" was the generator. Now excluded.
- `ack_lost` on `get_tuple` was not implemented and showed up as a swallowed error. Fixed.
- A `Command(resume=...)` after a failed `__interrupt__` write works (the node re-runs and
  takes the value): not a defect.
- Subgraph nodes re-run although their own checkpoints and writes were stored
  (`rerun_after_saved|ack_lost|put|async`, 20/20): the parent checkpoint was never stored, the
  resumed parent task gets a new id and namespace, the child history is orphaned. At-least-once.

## Ordering-dependent (not reported as defects)
Frequency of the smallest collected case over 20 reruns, half with `sys.setswitchinterval(1e-6)`
(`python tools/fuzz_replay.py SIG 20`):
- `sync_async_diff:surfaced|crash|put_writes|async` (raise-once node next to a crashed write:
  which error the caller gets): 13/20.
- `saver_diff:starts|fail|put_writes|sync` (two parallel `interrupt()` nodes, the n-th
  `__interrupt__` write is a different node from run to run): 0/20 on replay.
- `baseline_sync_async:starts|-|-|sync` (no fault; subgraph next to a raise-once node, `ainvoke`
  ran the inner node twice once): 0/20 on replay.

## Not triaged
- `rerun_after_saved|*|get_tuple|exit` with `error_handler` next to `interrupt()` (20/20): the
  handler runs again on `Command(resume=...)`. Looks like #9002; not minimised.
