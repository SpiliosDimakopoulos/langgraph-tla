"""A real graph twice: the proxy under invoke/ainvoke; the cost of a partial put_writes.

Not part of the saver checks. It shows (1) that FaultProxy is accepted by the
runtime in the three durability modes, sync and async, and that a second saver
resumes after the crash; (2) why failed_call_atomic matters: the runtime takes
any pending write of a task as proof the task finished.
"""

from __future__ import annotations

import asyncio
import sqlite3
import threading

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.checkpoint.sqlite import SqliteSaver
from langgraph.graph import END, START, StateGraph
from typing_extensions import TypedDict

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from recovery import Fault, FaultProxy, SimulatedCrash  # noqa: E402


class State(TypedDict, total=False):
    a: str
    b: object


def build(saver, runs, poison=False):
    def node(state):
        runs["n"] += 1
        bad = poison and runs["n"] == 1
        return {"a": f"run{runs['n']}", "b": threading.Lock() if bad else "fine"}

    g = StateGraph(State)
    g.add_node("node", node)
    g.add_edge(START, "node")
    g.add_edge("node", END)
    return g.compile(checkpointer=saver)


def proxy_under_runtime(durability: str, use_async: bool) -> None:
    inner, runs, cfg = InMemorySaver(), {"n": 0}, {"configurable": {"thread_id": "t"}}
    proxy = FaultProxy(inner)
    proxy.arm(Fault("put", occurrence=0 if durability == "exit" else 1))
    graph = build(proxy, runs)
    try:
        if use_async:
            asyncio.run(graph.ainvoke({"a": "in"}, cfg, durability=durability))
        else:
            graph.invoke({"a": "in"}, cfg, durability=durability)
        first = "returned"
    except SimulatedCrash as e:
        first = f"SimulatedCrash({e})"
    tup = inner.get_tuple(cfg)
    out = (
        build(inner, runs).invoke(None, cfg, durability=durability)
        if tup
        else "nothing stored"
    )
    print(
        f"  {durability:5s} {'ainvoke' if use_async else 'invoke ':7s} first: {first} | "
        f"resume on the store: {out} | node runs: {runs['n']}"
    )


def partial_batch(saver, durability: str) -> None:
    runs, cfg = {"n": 0}, {"configurable": {"thread_id": "t"}}
    graph = build(saver, runs, poison=True)
    try:
        graph.invoke({"a": "in"}, cfg, durability=durability)
    except TypeError as e:
        first = f"TypeError({str(e)[:40]})"
    snap = graph.get_state(cfg)
    out = graph.invoke(None, cfg, durability=durability)
    print(
        f"  {type(saver).__name__:13s} {durability:5s} first: {first} | next: {snap.next} | "
        f"resume -> {out} | node runs: {runs['n']}"
    )


if __name__ == "__main__":
    print(
        "FaultProxy(InMemorySaver) in a real run, crash before the put after the node:"
    )
    for durability in ("sync", "async", "exit"):
        for use_async in (False, True):
            proxy_under_runtime(durability, use_async)
    print(
        "  (async/ainvoke: the node's put_writes was still in the background when the put\n"
        "   crashed, so nothing of the node was durable and it ran again: schedule-dependent.)"
    )
    print("\nNode returns {'a': ok, 'b': a lock} once; put_writes raises on 'b':")
    for durability in ("sync", "async"):
        partial_batch(InMemorySaver(), durability)
        partial_batch(
            SqliteSaver(sqlite3.connect(":memory:", check_same_thread=False)),
            durability,
        )
