"""Enumerate every crash and write-failure point of two graphs, per durability mode and saver.

Each test only checks that every point was run and recorded. What the points
show is read in results/table.md (tools/make_table.py), not asserted here.

Every run follows an order of saver calls and node runs taken from the memory
saver (crashpoints.py, take_turn), so that savers are compared on one schedule:
an async run follows the sync run, where every write is awaited; a faulted run
follows the unfaulted one up to call k, and on the other savers also what the
memory saver did after it.
The postgres saver runs only where POSTGRES_URL points at a server (CI).
"""
import json
import os
import pathlib

import pytest

from crashpoints import run_cell
from graphs import assert_pinned, charge_graph, handler_graph

RESULTS = pathlib.Path(__file__).resolve().parent.parent / "results"
OUT = {
    "memory": RESULTS / "crashpoints.json",
    "sqlite": RESULTS / "crashpoints_sqlite.json",
    "postgres": RESULTS / "crashpoints_postgres.json",
}
NEEDS_SERVER = pytest.mark.skipif("POSTGRES_URL" not in os.environ, reason="POSTGRES_URL not set")

GRAPHS = {
    "charge": (charge_graph, {"n": 1, "charges": []}, "charge"),
    "handler": (handler_graph, {"log": []}, "h"),
}


def through_call(events, k):
    """The events up to and including saver call k."""
    at = [i for i, e in enumerate(events) if not e.startswith("node:")][k]
    return events[:at + 1]


def _record(out, key, value):
    data = json.loads(out.read_text(encoding="utf-8")) if out.exists() else {}
    data[key] = value
    out.write_text(json.dumps(data, indent=1, sort_keys=True) + "\n", encoding="utf-8")


@pytest.mark.parametrize("graph", sorted(GRAPHS))
@pytest.mark.parametrize("fault", ["crash", "fail"])
@pytest.mark.parametrize("mode", ["sync", "async", "exit"])
@pytest.mark.parametrize("backend", ["memory", "sqlite",
                                     pytest.param("postgres", marks=NEEDS_SERVER)])
def test_every_point(backend, mode, fault, graph):
    assert_pinned()
    factory, first_input, key = GRAPHS[graph]

    def run(saver, run_mode=mode, **fault_and_order):
        return run_cell(saver, factory, first_input, key, run_mode, **fault_and_order)

    _, order = run("memory", "sync" if mode == "async" else mode)
    base, _ = run("memory", order=order)
    calls = base["calls"]
    assert len(calls) >= 1
    cells = [run("memory", fault=fault, k=k, order=through_call(order, k))
             for k in range(len(calls))]
    if backend != "memory":
        base, _ = run(backend, order=order)
        cells = [run(backend, fault=fault, k=k, order=events)
                 for k, (_, events) in enumerate(cells)]
    for k, (c, _) in enumerate(cells):
        # every crash point is reached; a failure is injected exactly at put_writes calls
        expect = fault == "crash" or calls[k].startswith("put_writes")
        assert c["reached"] == expect, (k, calls[k])
    _record(OUT[backend], f"{graph}/{mode}/{fault}",
            {"baseline": base, "cells": [c for c, _ in cells]})
