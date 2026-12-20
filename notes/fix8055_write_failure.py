"""What collecting every write future (PR #8055's idea, on 1.3.5) does when a
put_writes call fails. Two model verdicts, run on the real loop:

8039_fix_rerun: one node, its write fails. Without the patch the step is
saved and the error comes at the end; with it the save raises, nothing is
saved, and a retry runs the node again.

dropped_write_error_fix8055: a succeeds and its write fails, b raises in the
same step. The step never reaches the save, so the patch changes nothing:
the caller gets b's error only.

Run from the repo root: python notes/fix8055_write_failure.py
"""
import contextlib
import sys

sys.path.insert(0, "tests")
from faults import FailWritesSaver  # noqa: E402
from graphs import assert_pinned, charge_graph  # noqa: E402
from patches import append_all_futures  # noqa: E402
from test_candidate_dropped_write_error import FailChannelOnce, build, chain  # noqa: E402

CFG = {"configurable": {"thread_id": "t"}}


def one_node(label):
    counter = {"charge": 0}
    graph = charge_graph(counter, FailWritesSaver("charges"))
    try:
        graph.invoke({"n": 1}, CFG, durability="sync")
        first = "nothing"
    except Exception as e:
        first = type(e).__name__
    step = graph.get_state(CFG).metadata["step"]
    graph.invoke(None, CFG, durability="sync")
    print(f"{label}: one node: raised {first}, saved step {step}, "
          f"side effect ran {counter['charge']} time(s) after a retry")


def two_nodes(label):
    calls = {"a": 0, "b": 0}
    graph = build(calls, FailChannelOnce())
    try:
        graph.invoke({"log": []}, CFG, durability="sync")
        first = ["nothing"]
    except Exception as e:
        first = chain(e)
    graph.invoke(None, CFG, durability="sync")
    print(f"{label}: a ok + b raises: caller got {first}, a ran {calls['a']} time(s) after a retry")


assert_pinned()
for label, patch in (("1.3.5", contextlib.nullcontext), ("1.3.5 + all futures", append_all_futures)):
    with patch():
        one_node(label)
        two_nodes(label)
