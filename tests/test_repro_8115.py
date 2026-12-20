"""#8115: two concurrent put_writes calls lose a pending write.

put_writes rebuilds checkpoint_pending_writes and extends it with no lock
(_loop.py L522-524, L543). TLC's shortest trace (results/tlc_8115.out) is
X: Read, Assign; Y: Read; X: Extend; Y: Assign, Extend. This test forces
another order the model also flags: A: Read; B: Read, Assign, Extend;
A: Assign, Extend. With durability="exit"
the pending writes are saved when the step fails, so b's lost write means b
runs again on resume. Earlier reports in #8115 showed the race with real
threads; here the schedule is forced.
"""
from graphs import assert_pinned
from race import run_race


def test_repro_8115():
    assert_pinned()
    calls, saved = run_race()
    assert "a_out" in saved and "b_out" not in saved
    assert calls["a"] == 1
    assert calls["b"] == 2
