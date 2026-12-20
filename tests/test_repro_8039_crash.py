"""#8039 on the in-memory mirror: a crash at the checkpoint save re-runs the node.

TLC trace (results/tlc_8039_buggy.out): RunNode -> PutBegin -> Crash ->
Resume -> RunNode (the write is still "submitted" when PutBegin fires). The node's write was submitted but not
yet durable when the save of the next checkpoint began, so the restarted run
finds no pending write and executes the side effect again.

Claim: the in-memory mirror of this crash differs from the fixed variant
(test_fixed_8039_crash), not that this is the production failure as reported.
Earlier reports in the #8039 thread showed the double execution with real
savers; this test pins the ordering that is enough for it.
"""
from crash import CrashAtPutSaver, run_crash_then_resume
from graphs import assert_pinned, charge_graph


def test_repro_8039_crash():
    assert_pinned()
    saver = CrashAtPutSaver(hold_channel="charges", crash_step=1)
    charges, out = run_crash_then_resume(charge_graph, saver)
    assert charges == 2
    assert out["charges"] == ["c2"]
