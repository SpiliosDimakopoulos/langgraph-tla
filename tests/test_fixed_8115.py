"""Mirror of test_repro_8115 with put_writes under a lock: nothing is lost."""
from graphs import assert_pinned
from patches import lock_put_writes
from race import run_race


def test_fixed_8115():
    assert_pinned()
    calls, saved = run_race(lock_patch=lock_put_writes)
    assert {"a_out", "b_out"} <= saved
    assert calls["b"] == 1
