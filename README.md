# langgraph-tla

A small TLA+ model of how LangGraph saves a superstep (node writes, the checkpoint, resume),
and pytest files that run each of the model's counterexamples against the real library.
Everything is pinned to `langgraph==1.3.5` and `langgraph-checkpoint==4.4.1`.

I wanted to know, for the three persistence bugs people keep hitting (#8039, #8115, #9002),
which order of events causes each one, and whether the proposed fixes are enough on the
current code, not on the base they were written against.

## What is mine and what is not

The three bugs were reported by others and already have reproductions in their threads.
I wrote the model knowing them, so a counterexample that matches a test shows the model and
the code agree. It is not a discovery. What this repo adds:

1. **Fix verdicts on 1.3.5.** Collecting every write future before the next save (the idea of
   PR #8055, and of #9992) is enough in the model for both crash ordering and write-failure
   propagation, because the 1.3.5 drain calls `.result()` on each future. On #8055's June base
   the drain did not re-raise, as I read that code, so the same change still let a checkpoint
   go past a failed write (there is no test for the old base, only the model variant). Both bases are in the model (`Variant = AppendAllFutures` and `OldBase8055`), and the
   1.3.5 one is a passing test (`tests/test_fixed_8039_*`).
2. **Two behaviours I have not seen reported**, each a test that passes on 1.3.5:
   - `tests/test_candidate_handler_write_failure.py`: with `durability="sync"`, when saving the
     error marker of a failed node fails, its `error_handler` still runs and the next
     checkpoint is saved; the write error comes only at the end of the run. In the async loop (`ainvoke`, same
     durability) it comes before the handler.
   - `tests/test_candidate_dropped_write_error.py`: when one node succeeds and another raises in
     the same step, and saving the first node's output fails, the caller only gets the node
     error. The write error is dropped (`BackgroundExecutor.__exit__` does not re-raise while
     an exception is already on its way), and the first node runs again on resume.
3. **A crash-point table** (`results/table.md`): every saver call of two small graphs, in all
   three durability modes, crashed or failed one at a time, then resumed. 53 rows. Most rows
   agree with the docs; the ones that do not are #9002 or the dropped write error above.
   Fifty-three rows are not fifty-three findings.

## What is modelled

`spec/LangGraphCheckpoint.tla` models one superstep's persistence: a node with an external
side effect, its `put_writes` (submitted, durable or failed), the checkpoint `put`, a crash and
resume (`Axis = "node"`); and a failing node with an error handler, its marker write, a failing
sibling and resume (`Axis = "handler"`). The main actions name the lines of
`langgraph/pregel/_loop.py` (1.3.5) it stands for. The model is the `durability="sync"` path
only; the async and exit modes are covered by the crash-point table, not by the spec. `Variant`
picks the code: `Main` (1.3.5), `AppendAllFutures`, `OldBase8055`, `Fix9034`, `HandlerRaise`.

`spec/PutWritesRace.tla` models two threads calling `PregelLoop.put_writes` at once (#8115).

Not modelled: subgraphs, interrupts, `Send`, more than one superstep in a row, real
databases. One crash and one write failure at most, no retry policy; every TLC run explores fewer than 50 distinct states.

## The traces in plain words

| cfg | result | what it says |
|---|---|---|
| 8039_buggy | NoReexecAfterCheckpointAttempt violated | node runs, its write is still in flight, the save starts, crash, resume runs the node again |
| 8039_fix | no error | all write futures awaited first: no re-run once the checkpoint save has begun |
| 8039_write_failure | NoCheckpointAfterFailedWrite violated | write fails, the next checkpoint is still saved |
| 8039_oldbase | NoCheckpointAfterFailedWrite violated | #8055 on its June base: crash ordering fixed, write failure not |
| 8039_oldbase_crash | no error | same base, crash only |
| exactly_once | ExactlyOnceSideEffect violated | a crash between the side effect and its write can repeat it: at-least-once is the best any variant gives |
| 9002 | HandlerAtMostOnce violated | a parallel node fails, resume runs the handler again |
| 9002_fix | no error | succeeded writes re-applied on resume (#9034) |
| handler_write | NoHandlerAfterFailedMarker violated | marker write fails, handler runs anyway |
| handler_write_fix | no error | the write error is raised before the handler |
| 8115 | NoLostPendingWrite violated | two threads filter and extend the pending list, one write is lost |
| 8115_lock | no error | a lock around the update |

The tests replay these orders on the real loop: `tests/test_repro_*.py` show the bug,
`tests/test_fixed_*.py` apply the fix as a patch (`tests/patches.py`) and show it gone. The
crash is simulated in memory (`tests/crash.py`): when the save begins, a copy of what is
durable is frozen and a fresh saver resumes from it. The #8115 interleaving is forced with
events inside `put_writes` (`tests/race.py`); TLC's shortest trace orders the two threads
differently from the forced one, the lost write is the same.

## Running it

```
python -m venv .venv && .venv/Scripts/python -m pip install -r requirements.txt
.venv/Scripts/python -m pytest tests -q
bash tools/get_tla.sh                                   # tla2tools.jar, checked against tools/tla2tools.sha256
bash tools/run_tlc.sh spec/8039_buggy.cfg results/tlc_8039_buggy.out
.venv/Scripts/python tools/make_table.py                # after tests/test_crashpoints.py
```

`notes/evidence/` has the issue reproductions I re-ran on 1.3.5 (#9002, #9397, #9748, #9749),
with their output. Recorded output goes through `tools/scrub.py` so no local path is kept.

## What I learned

- The barrier in `_put_checkpoint_after_previous` already propagates failures on 1.3.5. The
  #8039 defect is only that ordinary-channel futures are never handed to it.
- A failed `put_writes` is not silent on 1.3.5 in the simple case; it surfaces when the run
  ends, after the next checkpoint is already saved. In the two-node case it can be lost.
- Crash simulation in memory is enough to get deterministic tests if the crash freezes the
  durable state at the exact call, and nothing the dying process does afterwards counts.

## Limits

The model is an abstraction I wrote from reading the code; TLC says an order is enough in
the model, not that a PR is correct. The tests use `InMemorySaver`; Postgres or SQLite savers
may order writes differently.

## Credits

The bugs and their first reproductions: #8039 (and the SIGKILL repros by sajjadanwar0,
safal207, rushjam; cuhawk's in-process pytest; the four-variant comparison by LucaFrancoAtlas;
mstevens843's [crashpoint](https://github.com/mstevens843/crashpoint) and result check),
#8115 (binghaoxiaoha's end-to-end repro; the lock PRs #8114, #9668, #10219), #9002 (Rainmemery's
fix #9034). Fix work: #8055, #9992 (Devpaul-01), bigboateng/langgraph#1. The at-least-once point
was made in the #8039 thread by renezander030 and vasilisnasopoulos
([proofs](https://github.com/vasilisnasopoulos/vortex-dse-cslot-proofs)). Related: #9397, #9748,
#9749, #9765, safal207's
[recovery benchmark](https://github.com/safal207/ContractGraph-QA/tree/main/benchmarks/langgraph-recovery-safety-v0.1).
