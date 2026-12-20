"""#10246, several tasks: the sync loop starts the handler before the failed task is committed.

In a step with more than one task the loop thread wakes from
concurrent.futures.wait (_runner.py L294) when the failed future is finished,
which is before that future's done-callback has committed the task (on_done ->
commit, _runner.py L120-128, L588-628). schedule_error_handler then has no
marker future to wait for, so "ensure error + ERROR_SOURCE_NODE writes are
durable before handler runs" (_loop.py L1851-1854) waits for nothing and the
handler runs while those writes are not yet submitted.

Unforced, 498 of 500 runs took this order; in the others a had failed before
the runner attached its callback, which then ran on the loop thread itself
(_runner.py L118). Here a fails only after b has started, so the callback is
attached, and a's commit is held until the handler has started: a loop that
waited for the commit would never start it.
"""
import threading

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END, START, StateGraph
from langgraph.pregel import _loop

from graphs import WAIT, LogState


def test_candidate_handler_starts_before_failed_task_is_committed():
    b_started = threading.Event()
    handler_started = threading.Event()
    started_before_commit = []

    def a(state):
        assert b_started.wait(WAIT), "b never started"
        raise ValueError("a failed")

    def b(state):
        b_started.set()
        return {}

    def h(state):
        handler_started.set()
        return {"log": ["h"]}

    g = StateGraph(LogState)
    g.add_node("a", a, error_handler=h)
    g.add_node("b", b)
    for name in ("a", "b"):
        g.add_edge(START, name)
        g.add_edge(name, END)
    graph = g.compile(checkpointer=InMemorySaver())

    orig = _loop.PregelLoop.put_writes

    def put_writes(self, task_id, writes, *, cached=False):
        if any(channel == "__error_source_node__" for channel, _ in writes):
            started_before_commit.append(handler_started.wait(WAIT))
        orig(self, task_id, writes, cached=cached)

    _loop.PregelLoop.put_writes = put_writes
    try:
        out = graph.invoke({"log": []}, {"configurable": {"thread_id": "t"}}, durability="sync")
    finally:
        _loop.PregelLoop.put_writes = orig
    assert started_before_commit == [True]
    assert out["log"] == ["h"]
