# langgraph-tla

If your LangGraph agent uses a checkpointer and one save fails, you can lose more than that save, and
the exception does not tell you. Three ways, all still there in `langgraph` 1.3.6, the newest release
on 30 December 2026. To see them on the version you would install today (with
[uv](https://docs.astral.sh/uv/); no clone, API key or database needed):

```
uv run https://raw.githubusercontent.com/SpiliosDimakopoulos/langgraph-tla/main/lost.py
```

| What you can lose | When it happens | Issue | Versions |
|---|---|---|---|
| **The rest of the run.** The thread looks finished, `get_state().next` is `()`, but nodes are left. A loop that resumes while `state.next` skips it. | saving a checkpoint failed | [#10248][10248] | 0.6.0 to 1.3.6, and main |
| **The record of an error.** Your `error_handler` runs and its result is saved, although saving the error itself failed. | a node failed and so did the save of its error (`invoke`, `durability="sync"`) | [#10246][10246] | 1.2.0 (first with `error_handler`) to 1.3.6, and main |
| **A finished node's output.** The node runs again on resume, side effects included, and the exception you get is about another node. | one node raised, and saving the output of another in the same step failed | [#10249][10249] | 0.6.0 to 1.3.6, and main |

"Versions" is a sample: `lost.py` with `durability="sync"` on 12 releases from 0.6.0 to 1.3.6 and on
main at `50690188` (29 December 2026). Without uv: `pip install langgraph`, download [`lost.py`](lost.py), `python lost.py`.
The script makes one save fail on purpose; how often a real store fails this way is not measured here.

**What you can do today.** If your code decides that a thread is done with `not state.next`, check
`state.tasks` as well. In the first case it still holds the unfinished step; on a finished thread it
is empty:

```python
state = graph.get_state(config)
done = not state.next and not state.tasks
```

Other users have reproduced all three. None is fixed in a release as of 30 December 2026.

**Writing a checkpointer?** `validate_recovery` checks what it does when a save crashes, fails or is
sent twice. It has found defects in the DynamoDB, Valkey and Redis savers (item 5 below).

The cases come from a TLA+ model of one step (node writes, the checkpoint, resume), whose
counterexamples run as pytest on the real library, and from a fuzzer over generated graphs.

Related work: [Resume Means Resume](https://arxiv.org/abs/2608.03836) defines what resuming should
mean and measures five agent frameworks against it. This repository is narrower: LangGraph only,
and mostly what happens when a save fails.

Pinned to `langgraph==1.3.6` and `langgraph-checkpoint==4.4.2` (`requirements.txt`). The tests and
the crash-point table give the same results on 1.3.5 and 4.4.1, where this work was first done, and
the source files cited below did not change between the two. "1.3.5" in the text below holds for both.

It also covers three persistence bugs that others reported, [#8039][8039], [#8115][8115] and [#9002][9002]: which order of
events is enough for each, and what the proposed fixes do on 1.3.5. Two tools grew out of it:
crash-consistency checks any checkpoint saver can run (`recovery/`), and a differential fuzzer
over generated graphs (`fuzz/`).

## Run

The saver checks alone (item 5), from any directory:

```
pip install git+https://github.com/SpiliosDimakopoulos/langgraph-tla
```

Everything, from a clone:

```
python -m venv .venv
.venv/bin/python -m pip install -r requirements.txt     # Windows: .venv/Scripts/python
.venv/bin/python -m pytest tests -q
bash tools/run_tlc.sh spec/8039_buggy.cfg out.txt       # one cfg; compare with results/tlc_*.out
.venv/bin/python tools/make_table.py                    # results/table.md, after the tests
.venv/bin/python notes/fix8055_write_failure.py         # from the repo root
.venv/bin/python tools/run_recovery.py                  # results/recovery/; REDIS_URL etc. add savers
FUZZ_N=120 .venv/bin/python -m pytest tests/test_fuzz.py -q   # collects out/divergences.jsonl
.venv/bin/python tools/fuzz_replay.py                   # those divergences, one row per signature
```

TLC needs Java (CI uses 21), bash, curl and sha256sum. `tools/run_tlc.sh` fetches the pinned
`tla2tools.jar` and scrubs the output with `.venv/Scripts/python`, else the `python` on PATH.
CI (`.github/workflows/ci.yml`) fails if a cfg's verdict differs from the recorded one.

## What this adds

The three bugs and their repros are other people's (see Credits). New here:

1. **Collecting every write future before the save** (the idea of PRs [#8055][8055] and
   [#9992][9992]), on 1.3.5. It removes the early put (`8039_fix`, `tests/test_fixed_8039_*.py`).
   A failed write then fails the save: the next checkpoint is not saved and the retry runs the node again, where
   unpatched 1.3.5 saves the step and raises at the end (`8039_fix_rerun`,
   `notes/fix8055_write_failure.txt`). The write-failure tests cover `invoke` and `ainvoke`, `sync`
   and `async`. The dropped write error below stays
   (`dropped_write_error_fix8055`, same note).
2. **[#9034][9034] and write failures.** It stops the handler re-run on resume (`9002_fix`,
   `tests/test_fixed_9002.py`). If the error-marker write fails and a sibling node raises, the
   handler runs twice on 1.3.5 with and without it (`notes/handler_rerun_after_failed_marker.txt`,
   `9002_fix_write_failure`).
3. **Two behaviours with no earlier report**, each asserted by a test:
   - `tests/test_repro_10246_write_failure.py`, filed as [#10246][10246]: with `durability="sync"`, the marker write
     of a failed node fails, its `error_handler` runs anyway and the step is saved. Under
     `ainvoke` the write error is raised before the handler. With more than one task in the step
     the handler can be scheduled before the failed task is committed (a race: 200 of 200 runs
     here, 17 of 30 on surlymochan's machine), and then raising in that wait changes nothing
     (`tests/test_repro_10246_before_commit.py`).
   - `tests/test_candidate_dropped_write_error.py`, filed as [#10249][10249]: one node succeeds, another raises in the same
     step, and saving the first node's output fails. The caller gets only the node error and the
     first node runs again on resume, in all three durability modes.
4. **A crash-point table** (`results/table.md`): every saver call of two graphs in the three
   durability modes, crashed or failed one at a time, then resumed. 53 rows: 26 agree with the
   docs, 27 differ. All 27 are on the handler graph, whose unfaulted run already shows #9002; in
   11 of them a failed write also never reached the caller. SqliteSaver gives the same rows and
   CI runs PostgresSaver against them.
5. **Crash-consistency checks for any saver** (`recovery/`). A saver is registered with
   `@checkpointer_test` from `langgraph-checkpoint-conformance`, the suite third-party savers
   already run, and checked for what that suite leaves out: a crash or a failed call at a chosen
   `put` or `put_writes`, before the store sees it, or after the store took it and the answer was
   lost. Four families: `durable_after_crash`, `idempotent_retry`, `failed_call_atomic`,
   `concurrent_put_writes`. Each fails on a saver built to break it
   (`tests/test_recovery_teeth.py`). On 1.3.5 both SqliteSavers pass all four; InMemorySaver keeps
   the first half of a `put_writes` batch that raised. The CI job `savers` runs the same checks on
   PostgresSaver, AsyncRedisSaver, ValkeySaver, DynamoDBSaver and MongoDBSaver in service
   containers (`recovery/savers.py` names the environment variable each needs). Defects it
   found, each a standalone script in `recovery/repros/` that the same job runs: DynamoDBSaver
   keeps the stored part of a `put_writes` batch that failed, so a retried step skips the node
   and loses its other values
   ([langchain-aws#1620](https://github.com/langchain-ai/langchain-aws/issues/1620)); ValkeySaver
   lists a checkpoint twice when its `put` is sent again
   ([langchain-aws#1621](https://github.com/langchain-ai/langchain-aws/issues/1621)); RedisSaver
   gives a pydantic model in state back as a dict, so the node after a pause fails
   ([langgraph-redis#287](https://github.com/redis-developer/langgraph-redis/issues/287)).
   ```python
   # pip install git+https://github.com/SpiliosDimakopoulos/langgraph-tla
   from recovery import validate_recovery
   report = await validate_recovery(my_checkpointer)   # the @checkpointer_test object
   report.print_report()
   ```
6. **A differential fuzzer** (`fuzz/`). Hypothesis builds a graph of 2 to 5 nodes (optional
   reducers, raise-once nodes, `error_handler`, `RetryPolicy`, conditional edges, `Send`,
   `interrupt()`, subgraphs), picks one saver fault (fail, crash or lost answer on `put`,
   `put_writes` or `get_tuple`) and a durability mode, runs it on InMemorySaver and on a sqlite
   file through `invoke` and `ainvoke`, and resumes until the thread completes. The oracles are
   differences: faulted against clean, sync against async, saver against saver. Five findings are
   minimised to standalone scripts in `fuzz/findings/`, whose output CI checks; two had no
   earlier report: `get_state().next == ()` on a thread that still has nodes to run after a failed
   `put` ([#10248][10248]), and a write error that never reaches the caller when a later node
   raises ([#10249][10249]).

## The model

`spec/LangGraphCheckpoint.tla`: one superstep with `durability="sync"` on the `invoke` loop. The
step runs a set of nodes: `Ok` (side effect, output), `Handled` (raises, has an error handler),
`Flaky` (raises once, no handler). A write is `none`, `submitted`, `durable` or `failed`. Four
switches pick the code: `CollectAll` and `DrainRaises` (1.3.5 is FALSE, TRUE; #8055's idea on
1.3.5 is TRUE, TRUE), `HandlerReapply` (#9034), `HandlerDrainRaises` (a failed marker write is
raised before the handler). `CrashOn` and `FailOn` allow one crash and one failed `put_writes`.
`spec/PutWritesRace.tla`: two threads in `PregelLoop.put_writes` (#8115), with `UseLock`.

| action | code (1.3.5, `langgraph/pregel/`) |
|---|---|
| `RunNode`, `NodeFails` | `_runner.py` L588-628, `_loop.py` L544-583 |
| `HandlerRuns` | `_loop.py` L1845-1854, L890-955, `_runner.py` L316-334 |
| `StepStops`, `StepErrs` | `_runner.py` L341-344, `_executor.py` L118-127 |
| `PutBegin`, `PutDone` | `_loop.py` L1441-1447, L1810-1811 |
| `PutRaises` | `main.py` L3146-3147 |
| `RunEnds` | `_executor.py` L114-127 |

Not modelled: more than one step, subgraphs, interrupts, `Send`, `@task`, retry policies, a
failing `put`, `ainvoke`, the `async` and `exit` durability modes (those two are in the
crash-point table only).

## Replaying a trace

`python replay/replay.py` takes the counterexample of `dropped_write_error`, as TLC wrote it in JSON
(`replay/dropped_write_error.json`), makes langgraph 1.3.6 take its five steps, and compares seven of
the ten variables at the start and after every step. `status`, `seen` and `ckpt` are read from langgraph
and its saver; `runs`, `ts`, `wr` and `writeFailed` are recorded by the nodes and the saver of the script.
The script prints the three it does not compare: `flaked`, `crashed` and `hruns`. It controls the timing to force
the order of the trace: it holds both nodes, the save, and the caller's thread at two private functions
of langgraph. So it shows that langgraph can take these steps and that the caller then gets only the
node's error. It does not show that the steps come in this order by themselves, or that langgraph follows
the model in general; it is one trace, `invoke` with `durability="sync"` on `InMemorySaver`. Three controls must
diverge: `nofault` (the save succeeds), `nospec` (the trace claims the caller sees the write error)
and `chained` (langgraph patched to chain that error). The other tests are written by hand, not
generated from traces. To write the JSON again, run TLC 1.8.0 with `-dumpTrace json <file>`; the
1.7.4 jar pinned here does not have that option.

## TLC results

From `results/tlc_<cfg>.out`. 13 cfgs end in a violation, 10 in no error. States are distinct
states; on a violation, those found when TLC stopped. Three properties are action properties
(`PutWaitsForWrites`, `HandlerNotRerun`, `HandlerWaitsForMarker`), the rest are invariants;
`Terminates` is checked under weak fairness of the step relation.

| cfg | property | verdict | states | what it says |
|---|---|---|---|---|
| **Known bugs, 1.3.5** | | | | |
| 8039_buggy | PutWaitsForWrites | violated | 26 | the checkpoint is put while both node writes are in flight |
| 8039_write_failure | NoCheckpointPastFailedWrite | violated | 26 | a write fails, the checkpoint after the step is saved anyway |
| 8039_deferred_error | WriteFailureReported, Terminates | holds | 34 | that failure does reach the caller, when the run ends |
| 8039_main_no_rerun | ExactlyOnce, Terminates | holds | 34 | with a failed write and no crash, no node runs twice |
| 9002 | HandlerNotRerun | violated | 47 | handler output saved, sibling raises, resume runs the handler again |
| 8115 | NoLostPendingWrite | violated | 23 | two threads filter and extend the pending list, one write is lost |
| **Fix checks** | | | | |
| 8039_fix | PutWaitsForWrites, NoCheckpointPastFailedWrite, WriteFailureReported, Terminates | holds | 246 | `CollectAll`, two `Ok` nodes, crash and write failure on |
| 8039_fix_rerun | ExactlyOnce | violated | 30 | `CollectAll`: a failed write fails the save, the retry runs that node again |
| exactly_once | ExactlyOnce | violated | 28 | `CollectAll`: a crash between side effect and write repeats the node (at-least-once) |
| 8039_oldbase | NoCheckpointPastFailedWrite | violated | 80 | `CollectAll` with a drain that does not re-raise: saved past a failed write |
| 8039_oldbase_crash | PutWaitsForWrites, Terminates | holds | 85 | same switches, crash only |
| dropped_write_error_fix8055 | WriteFailureReported | violated | 16 | `CollectAll`: the step never reaches the save, the write error is still dropped |
| 9002_fix | HandlerNotRerun, Terminates | holds | 68 | `HandlerReapply`, no faults |
| 9002_fix_write_failure | HandlerNotRerun | violated | 119 | marker write fails, sibling raises, resume runs node and handler again |
| 9002_fix_all_faults | HandlerNotRerun | violated | 213 | handler output saved, crash before the marker lands, handler runs again (model only) |
| handler_write_fix | HandlerWaitsForMarker, WriteFailureReported, Terminates | holds | 26 | `HandlerDrainRaises`, a lone task |
| 8115_lock | MutualExclusion, NoLostPendingWrite, Terminates | holds | 21 | a lock around read, assign, extend |
| **Reported here: [#10246][10246] and [#10249][10249]** | | | | |
| handler_write | HandlerWaitsForMarker | violated | 6 | marker write fails, the handler runs |
| dropped_write_error | WriteFailureReported | violated | 16 | `Ok` write fails, `Flaky` node raises, the caller gets the node error only |
| dropped_write_error_rerun | ExactlyOnce | violated | 26 | same run, then resume: the `Ok` node runs again |
| **Termination, three node kinds, crash and write failure on** | | | | |
| terminates_main | Terminates | holds | 7,116 | 1.3.5 |
| terminates_all_fixes | Terminates | holds | 6,287 | all four switches TRUE |
| terminates_oldbase | Terminates | holds | 6,282 | `CollectAll`, drain does not re-raise |

`tests/test_repro_*.py` show each known bug on the real loop and `tests/test_fixed_*.py` are the
same tests with the fix applied (`tests/patches.py`). The crash is simulated in memory
(`tests/crash.py`): when the save begins, a copy of what is durable is frozen and a fresh saver
resumes from it. The #8115 order is forced with events inside `put_writes` (`tests/race.py`); it
is not TLC's shortest trace, the lost write is the same.

## Notes

- The repros and notes use `InMemorySaver`; the crash-point table also runs on SqliteSaver
  and PostgresSaver. A passing cfg means the ordering holds in the
  model, not that a PR is correct: `8039_fix` has no failing sibling and `handler_write_fix`
  has one task; the rows next to them show the rest.
- `DrainRaises = FALSE` is my reading of #8055's June base. That base was not run, so
  `8039_oldbase*` and `terminates_oldbase` are model only.
- `notes/proposed_fixes.md`: the fixes others proposed for #8039, #10246, #10248 and #10249, run
  against the repros here.
- `notes/evidence/` has issue repros re-run on 1.3.5 with their output (#9002, #9397, #9748,
  #9749). Recorded output goes through `tools/scrub.py`, which removes local paths.

## Credits

- [#8039][8039]: SIGKILL repros by sajjadanwar0, safal207 and rushjam; cuhawk's in-process
  pytest; the four-variant comparison by LucaFrancoAtlas; mstevens843's
  [crashpoint](https://github.com/mstevens843/crashpoint) and result check. The at-least-once
  point was made in that thread by renezander030 and vasilisnasopoulos
  ([proofs](https://github.com/vasilisnasopoulos/vortex-dse-cslot-proofs)).
- [#8115][8115]: binghaoxiaoha's end-to-end repro; the lock PRs
  [#8114](https://github.com/langchain-ai/langgraph/pull/8114),
  [#9668](https://github.com/langchain-ai/langgraph/pull/9668) and
  [#10219](https://github.com/langchain-ai/langgraph/pull/10219).
- [#9002][9002]: Rainmemery's fix [#9034][9034].
- Fix work for #8039: [#8055][8055], [#9992][9992] (Devpaul-01), bigboateng/langgraph#1.
- Related: [#9397](https://github.com/langchain-ai/langgraph/issues/9397),
  [#9748](https://github.com/langchain-ai/langgraph/issues/9748),
  [#9749](https://github.com/langchain-ai/langgraph/issues/9749),
  [#9765](https://github.com/langchain-ai/langgraph/pull/9765), and safal207's
  [recovery benchmark](https://github.com/safal207/ContractGraph-QA/tree/main/benchmarks/langgraph-recovery-safety-v0.1).

[8039]: https://github.com/langchain-ai/langgraph/issues/8039
[8115]: https://github.com/langchain-ai/langgraph/issues/8115
[9002]: https://github.com/langchain-ai/langgraph/issues/9002
[8055]: https://github.com/langchain-ai/langgraph/pull/8055
[9992]: https://github.com/langchain-ai/langgraph/pull/9992
[9034]: https://github.com/langchain-ai/langgraph/pull/9034
[10246]: https://github.com/langchain-ai/langgraph/issues/10246
[10248]: https://github.com/langchain-ai/langgraph/issues/10248
[10249]: https://github.com/langchain-ai/langgraph/issues/10249
