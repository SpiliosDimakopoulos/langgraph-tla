# Fixes others proposed, run against this repo's repros

2026-12-23. Each diff (without its tests) applied to its own copy of langgraph 1.3.5, whose
`_loop.py`, `_runner.py` and `_executor.py` equal main at 88bcebd3. A repro test asserts the bug, so
it failing on that assertion (checked for each) means the bug is gone. None of these changes is merged.

| issue | change | result |
|---|---|---|
| #8039 | LucaFrancoAtlas's one condition: every write future joins `_delta_write_futs` | both #8039 repros gone; the write failure in all four of `invoke`/`ainvoke` with `sync`/`async` |
| #10246 | PR #10273 by Abhiram-745 (closed by the bot, no assignment) | both #10246 repros gone. The issue's script, 60 runs per cell and 40 more at a 1e-6 switch interval: the marker is saved before the handler in every cell, and a failed marker write stops the handler in every cell, `invoke` and `ainvoke` |
| #10248 | Shanmukh-l33t, commit ec79569a | `next` is `('b',)` in `fuzz/findings/01`, durability `sync` and `async`; same with its calls changed to `ainvoke` and `aget_state` |
| #10249 | Shanmukh-l33t, commit e5fbc0c0 | the write error reaches the caller as `__context__`, but under `invoke` the two exceptions form a cycle (below) |

`python notes/fix10249_exception_cycle.py` with that commit's `_executor.py`:

```
same step  invoke ['ValueError', 'OSError', 'CYCLE']
same step  ainvoke ['ValueError', 'OSError']
later step invoke ['ValueError', 'OSError', 'CYCLE']
later step ainvoke ['ValueError', 'OSError']
```

On 1.3.5 all four lines are `['ValueError']`. Reading the failure with `task.exception()`, as the
async half of the same commit does, raises nothing inside `__exit__` and so sets no context.

## How often the handler starts first (#10246, two tasks, no failed write)

It is a race, not a fixed order. Here 200 of 200 runs of the issue's script; surlymochan, on another
machine, 17 of 30. The runs where the write itself fails came out the same on both.
