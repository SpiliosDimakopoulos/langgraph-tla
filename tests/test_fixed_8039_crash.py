"""Mirror of test_repro_8039_crash with every put_writes future awaited first.

TLC (results/tlc_8039_fix.out, Variant = AppendAllFutures): with the save
waiting for all writes of its step, the write is durable before the save
begins, so the restarted run reuses it and the node runs once.
"""
from crash import CrashAtPutSaver, run_crash_then_resume
from graphs import assert_pinned, charge_graph
from patches import append_all_futures


def test_fixed_8039_crash():
    assert_pinned()
    saver = CrashAtPutSaver(hold_channel="charges", crash_step=1)
    with append_all_futures():
        charges, out = run_crash_then_resume(charge_graph, saver)
    assert charges == 1
    assert out["charges"] == ["c1"]
