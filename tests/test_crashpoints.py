"""Every crash and write-failure point of two graphs, per durability mode and saver.

Each run asserts for itself that its fault was hit once, that only expected
errors were raised and that the final state fits the node counters
(crashpoints.py). Here the records are compared with the recorded ones in
results/, which tools/make_table.py regenerates and turns into results/table.md;
what the points show is read there, not asserted. No test writes to results/.

The postgres saver runs only where POSTGRES_URL points at a server (CI). It
has no recorded file: CI prints where it differs from the memory saver.
"""
import json
import os
import pathlib

import pytest

from crashpoints import GRAPHS, MODES, in_submission_order, points

RESULTS = pathlib.Path(__file__).resolve().parent.parent / "results"
RECORDED = {"memory": "crashpoints.json", "sqlite": "crashpoints_sqlite.json"}
NEEDS_SERVER = pytest.mark.skipif("POSTGRES_URL" not in os.environ, reason="POSTGRES_URL not set")


@pytest.mark.parametrize("graph", sorted(GRAPHS))
@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("backend", ["memory", "sqlite",
                                     pytest.param("postgres", marks=NEEDS_SERVER)])
def test_every_point(backend, mode, graph):
    with in_submission_order():
        found = points(backend, graph, mode)
    assert len(found["crash"]) == len(found["baseline"]["calls"])
    if backend in RECORDED:
        recorded = json.loads((RESULTS / RECORDED[backend]).read_text(encoding="utf-8"))
        assert found == recorded[f"{graph}/{mode}"]
