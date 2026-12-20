"""Enumerate every crash and write-failure point of two graphs, per durability mode.

Each test only checks that every point was run and recorded. What the points
show is read in results/table.md (tools/make_table.py), not asserted here.
"""
import json
import pathlib

import pytest

from crashpoints import run_cell
from graphs import assert_pinned, charge_graph, handler_graph

OUT = pathlib.Path(__file__).resolve().parent.parent / "results" / "crashpoints.json"

GRAPHS = {
    "charge": (charge_graph, {"n": 1, "charges": []}, "charge"),
    "handler": (handler_graph, {"log": []}, "h"),
}


def _record(key, value):
    data = json.loads(OUT.read_text(encoding="utf-8")) if OUT.exists() else {}
    data[key] = value
    OUT.write_text(json.dumps(data, indent=1, sort_keys=True) + "\n", encoding="utf-8")


@pytest.mark.parametrize("graph", sorted(GRAPHS))
@pytest.mark.parametrize("fault", ["crash", "fail"])
@pytest.mark.parametrize("mode", ["sync", "async", "exit"])
def test_every_point(mode, fault, graph):
    assert_pinned()
    factory, first_input, key = GRAPHS[graph]
    base = run_cell(factory, first_input, key, mode)
    n = len(base["calls"])
    assert n >= 1
    cells = [run_cell(factory, first_input, key, mode, fault, k) for k in range(n)]
    for k, c in enumerate(cells):
        # every crash point is reached; a failure is injected exactly at put_writes calls
        expect = fault == "crash" or base["calls"][k].startswith("put_writes")
        assert c["reached"] == expect, (k, base["calls"][k])
    _record(f"{graph}/{mode}/{fault}", {"baseline": base, "cells": cells})
