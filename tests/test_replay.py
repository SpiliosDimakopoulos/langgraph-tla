"""replay/replay.py: the trace is followed, and each control diverges at its own step."""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parents[1] / "replay"))

from replay import replay


@pytest.mark.parametrize("delay", [0, 50])
@pytest.mark.parametrize("mode, result", [
    ("trace", "REPRODUCED: the caller got RuntimeError('b failed')"),
    ("nofault", "DIVERGED at step 4: wr "),
    ("nospec", "DIVERGED at step 6: seen model=write library=node"),
    ("chained", "DIVERGED at step 6: seen model=node library=write"),
])
def test_replay(mode, result, delay):
    assert replay(mode, delay).startswith(result)
