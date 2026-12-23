"""Force the #8115 interleaving inside the real PregelLoop.put_writes.

Thread A (the thread that commits task a) starts its put_writes and, while it
reads checkpoint_pending_writes (the list comprehension at _loop.py L522-524),
it is held. Thread B then
runs its whole put_writes, and only afterwards A goes on: A assigns the
filtered copy it read, which does not have B's write. Under the lock of
patches.lock_put_writes B cannot enter while A holds it; the scheduler sees
the lock taken and lets A go on first.
"""
import contextlib
import operator
import threading
from typing import Annotated

from typing_extensions import TypedDict

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END, START, StateGraph
from langgraph.pregel import _loop

from graphs import WAIT, wait_committed


class Schedule:
    def __init__(self):
        self.b_started = threading.Event()
        self.a_reading = threading.Event()
        self.go_on = threading.Event()
        self.a_thread = None


class HeldList(list):
    def __init__(self, items, sched):
        super().__init__(items)
        self.sched = sched

    def __iter__(self):
        if threading.get_ident() == self.sched.a_thread:
            self.sched.a_reading.set()
            assert self.sched.go_on.wait(WAIT), "thread A was never let go on"
        return super().__iter__()


def install(sched):
    cls = _loop.PregelLoop
    orig = cls.put_writes

    def put_writes(self, task_id, writes, *, cached=False):
        chans = {c for c, _ in writes}
        if "a_out" in chans:
            sched.a_thread = threading.get_ident()
            self.checkpoint_pending_writes = HeldList(self.checkpoint_pending_writes, sched)
        if "b_out" in chans:
            assert sched.a_reading.wait(WAIT), "thread A never started reading"
            lock = getattr(self, "_pending_writes_lock", None)
            if lock is not None and lock.locked():
                sched.go_on.set()
        orig(self, task_id, writes, cached=cached)
        if "b_out" in chans:
            sched.go_on.set()

    cls.put_writes = put_writes
    return lambda: setattr(cls, "put_writes", orig)


class RaceState(TypedDict):
    a_out: Annotated[list, operator.add]
    b_out: Annotated[list, operator.add]
    c_out: Annotated[list, operator.add]


def race_graph(calls, sched):
    """a, b and c run in one step; c fails once, after a and b have written."""
    saver = InMemorySaver()

    # a finishes only once b has started, and b only once a is held in its
    # put_writes: every task's commit then runs on its own worker thread,
    # never on the thread that is still submitting tasks.
    def a(state):
        calls["a"] += 1
        assert sched.b_started.wait(WAIT), "b never started"
        return {"a_out": ["a"]}

    def b(state):
        calls["b"] += 1
        sched.b_started.set()
        assert sched.a_reading.wait(WAIT), "thread A never started reading"
        return {"b_out": ["b"]}

    def c(state):
        calls["c"] += 1
        if calls["c"] == 1:
            wait_committed(saver, "a")
            wait_committed(saver, "b")
            raise RuntimeError("c fails once")
        return {"c_out": ["c"]}

    g = StateGraph(RaceState)
    for name, fn in (("a", a), ("b", b), ("c", c)):
        g.add_node(name, fn)
        g.add_edge(START, name)
        g.add_edge(name, END)
    return g.compile(checkpointer=saver)


def run_race(fix=contextlib.nullcontext):
    """Run once with the forced schedule (durability="exit": the pending
    writes are saved when the step fails), then resume; returns the calls.

    fix is a patch of PregelLoop.put_writes; the schedule is installed over it.
    """
    calls = {"a": 0, "b": 0, "c": 0}
    sched = Schedule()
    cfg = {"configurable": {"thread_id": "t"}}
    with fix():
        undo = install(sched)
        try:
            graph = race_graph(calls, sched)
            try:
                graph.invoke({}, cfg, durability="exit")
            except RuntimeError as e:
                if str(e) != "c fails once":
                    raise
            else:
                raise AssertionError("c did not fail")
        finally:
            undo()
    saved = {c for _, c, _ in graph.checkpointer.get_tuple(cfg).pending_writes}
    graph.invoke(None, cfg, durability="exit")
    return calls, saved
