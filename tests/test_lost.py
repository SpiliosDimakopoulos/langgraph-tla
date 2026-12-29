"""The script the README opens with must keep showing what the README says."""
import contextlib
import io

import pytest

import lost


@pytest.mark.parametrize("issue, title, case", lost.CASES, ids=[str(c[0]) for c in lost.CASES])
def test_case_still_happens(issue, title, case):
    with contextlib.redirect_stdout(io.StringIO()):
        assert case()
