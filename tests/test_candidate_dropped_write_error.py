"""Candidate: a failed put_writes is dropped when a node error ends the same step.

Found by the crash-point table (rows `fail` with error seen = no). Two nodes
run in one step; a succeeds, b raises. If saving a's write fails, the caller
gets b's RuntimeError only: the write error is neither raised nor chained
(BackgroundExecutor.__exit__ in langgraph/pregel/_executor.py re-raises task
errors only when no exception is already propagating). a's result is not in
the saved state, so a resume runs a again although the caller was never told
that its write was lost.
"""
import operator
from typing import Annotated

import pytest
from typing_extensions import TypedDict

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END, START, StateGraph

from graphs import assert_pinned


class WriteFailed(OSError):
    pass


class FailChannelOnce(InMemorySaver):
    def __init__(self):
        super().__init__()
        self.failed = 0

    def put_writes(self, config, writes, task_id, task_path=""):
        if self.failed == 0 and [c for c, _ in writes] == ["log"]:
            self.failed += 1
            raise WriteFailed("put_writes failed for a's output")
        return super().put_writes(config, writes, task_id, task_path)


class S(TypedDict):
    log: Annotated[list, operator.add]


def build(calls, saver):
    def a(state):
        calls["a"] += 1
        return {"log": ["a"]}

    def b(state):
        calls["b"] += 1
        if calls["b"] == 1:
            raise RuntimeError("b failed")
        return {}

    g = StateGraph(S)
    g.add_node("a", a)
    g.add_node("b", b)
    g.add_edge(START, "a")
    g.add_edge(START, "b")
    g.add_edge("a", END)
    g.add_edge("b", END)
    return g.compile(checkpointer=saver)


def chain(e):
    out = []
    while e is not None:
        out.append(type(e).__name__)
        e = e.__cause__ or e.__context__
    return out


@pytest.mark.parametrize("mode", ["sync", "async", "exit"])
def test_write_error_dropped_and_node_reruns(mode):
    assert_pinned()
    calls = {"a": 0, "b": 0}
    saver = FailChannelOnce()
    graph = build(calls, saver)
    cfg = {"configurable": {"thread_id": "t"}}
    with pytest.raises(RuntimeError) as info:
        graph.invoke({"log": []}, cfg, durability=mode)
    assert saver.failed == 1
    assert "WriteFailed" not in chain(info.value)
    graph.invoke(None, cfg, durability=mode)
    assert calls["a"] == 2
