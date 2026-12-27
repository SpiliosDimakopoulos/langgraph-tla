"""The small graphs the tests and the crash-point table run.

Tasks of one step run on a thread pool, and a node that has returned is not
committed yet: the runner hands its writes to PregelLoop.put_writes from the
future's done-callback (_runner.py L120-128, L588-628), while the loop
thread can already act on the finished future (concurrent.futures.wait,
_runner.py L294). Where a graph needs one task's commit before another node
acts, the node waits for it with wait_committed; no order is left to timing.
"""
import collections
import operator
import threading
import weakref
from typing import Annotated

from langchain_core.runnables import RunnableConfig
from typing_extensions import TypedDict

from langgraph._internal._constants import ERROR_SOURCE_NODE
from langgraph.graph import END, START, StateGraph
from langgraph.pregel import _loop

WAIT = 5

_commits = threading.Condition()
_committed = weakref.WeakKeyDictionary()
_enter = _loop.SyncPregelLoop.__enter__
_put_writes = _loop.PregelLoop.put_writes


def _new_invocation(self):
    if self.checkpointer is not None:
        with _commits:
            _committed[self.checkpointer] = collections.Counter()
    return _enter(self)


def _note_commit(self, task_id, writes, *, cached=False):
    _put_writes(self, task_id, writes, cached=cached)
    task = getattr(self, "tasks", {}).get(task_id)
    if task is not None and self.checkpointer is not None:
        with _commits:
            _committed.setdefault(self.checkpointer, collections.Counter())[task.name] += 1
            _commits.notify_all()


_loop.SyncPregelLoop.__enter__ = _new_invocation
_loop.PregelLoop.put_writes = _note_commit


def wait_committed(checkpointer, task_name):
    """Block until the invocation running on this saver has taken the task's writes."""
    with _commits:
        assert _commits.wait_for(lambda: _committed[checkpointer][task_name], WAIT), \
            f"{task_name} was never committed"


class TransientFailure(RuntimeError):
    pass


class ChargeState(TypedDict):
    n: int
    charges: Annotated[list, operator.add]


def charge_graph(counter, checkpointer):
    """One node with an external side effect (a charge), the #8039 shape."""

    def charge(state):
        counter["charge"] += 1
        return {"charges": [f"c{counter['charge']}"]}

    g = StateGraph(ChargeState)
    g.add_node("charge", charge)
    g.add_edge(START, "charge")
    g.add_edge("charge", END)
    return g.compile(checkpointer=checkpointer)


class LogState(TypedDict):
    log: Annotated[list, operator.add]


def handler_graph(calls, checkpointer):
    """The graph from issue #9002: a fails into handler h, b fails once.

    The issue needs a handler that has succeeded when b fails, so within one
    invocation: h runs after a's error writes are committed; b fails after
    h's write is committed. A resume runs again what has no saved write, so
    it may run h without a (_loop.py L936-955). There the order is a, b, h: b
    waits for a's error writes and h for b's write, unless they are saved.
    """
    a_failed = threading.Event()

    def saved_writes(config):
        thread = {"configurable": {"thread_id": config["configurable"]["thread_id"]}}
        saved = checkpointer.get_tuple(thread)
        return saved.pending_writes if saved else []

    def a(state):
        calls["a"] += 1
        a_failed.set()
        raise ValueError("a failed")

    def h(state, config: RunnableConfig):
        if a_failed.is_set():
            a_failed.clear()
            wait_committed(checkpointer, "a")
        if calls["b"] and not any(value == ["b ok"] for _, _, value in saved_writes(config)):
            wait_committed(checkpointer, "b")
        calls["h"] += 1
        return {"log": [f"h#{calls['h']}"]}

    def b(state, config: RunnableConfig):
        if calls["b"] == 0:
            wait_committed(checkpointer, "__error_handler__a")
            calls["b"] += 1
            raise TransientFailure("b transient failure")
        if not any(channel == ERROR_SOURCE_NODE for _, channel, _ in saved_writes(config)):
            wait_committed(checkpointer, "a")
        calls["b"] += 1
        return {"log": ["b ok"]}

    g = StateGraph(LogState)
    g.add_node("a", a, error_handler=h)
    g.add_node("b", b)
    g.add_edge(START, "a")
    g.add_edge(START, "b")
    g.add_edge("a", END)
    g.add_edge("b", END)
    return g.compile(checkpointer=checkpointer)


def failing_with_handler(calls, checkpointer):
    """a fails into handler h; nothing else."""

    def a(state):
        calls["a"] += 1
        raise ValueError("a failed")

    def h(state):
        calls["h"] += 1
        return {"log": [f"h#{calls['h']}"]}

    g = StateGraph(LogState)
    g.add_node("a", a, error_handler=h)
    g.add_edge(START, "a")
    g.add_edge("a", END)
    return g.compile(checkpointer=checkpointer)
