"""Candidate: a failed put_writes is dropped when a node error ends the same step.

Found by the crash-point table (rows `fail` with error seen = no). Two nodes
run in one step; a succeeds, b raises. If saving a's write fails, the caller
gets b's RuntimeError only: the write error is neither raised nor chained
(BackgroundExecutor.__exit__ in langgraph/pregel/_executor.py re-raises task
errors only when no exception is already propagating). a's result is not in
the saved state, so a resume runs a again although the caller was never told
that its write was lost.
"""
import pytest

from langgraph.graph import END, START, StateGraph

from faults import FaultId, MemoryFaultSaver
from graphs import LogState, wait_committed


def build(calls, saver):
    def a(state):
        calls["a"] += 1
        return {"log": ["a"]}

    def b(state):
        calls["b"] += 1
        if calls["b"] == 1:
            wait_committed(saver, "a")
            raise RuntimeError("b failed")
        return {}

    g = StateGraph(LogState)
    g.add_node("a", a)
    g.add_node("b", b)
    g.add_edge(START, "a")
    g.add_edge(START, "b")
    g.add_edge("a", END)
    g.add_edge("b", END)
    return g.compile(checkpointer=saver)


def chain(e):
    """Every exception reachable from e, by cause and by context; a cycle ends the walk."""
    seen, todo = {}, [e]
    while todo:
        e = todo.pop()
        if e is not None and id(e) not in seen:
            seen[id(e)] = e
            todo += [e.__cause__, e.__context__]
    return [type(x).__name__ for x in seen.values()]


@pytest.mark.parametrize("mode", ["sync", "async", "exit"])
def test_write_error_dropped_and_node_reruns(mode):
    calls = {"a": 0, "b": 0}
    saver = MemoryFaultSaver("fail", FaultId("put_writes", 0, "a", "log"))
    graph = build(calls, saver)
    cfg = {"configurable": {"thread_id": "t"}}
    with pytest.raises(RuntimeError) as info:
        graph.invoke({"log": []}, cfg, durability=mode)
    assert saver.hit()
    assert "WriteFailed" not in chain(info.value)
    graph.invoke(None, cfg, durability=mode)
    assert calls["a"] == 2
