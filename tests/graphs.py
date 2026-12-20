"""The small graphs the tests and the crash-point table run."""
import importlib.metadata
import operator
from typing import Annotated

from typing_extensions import TypedDict

from langgraph.graph import END, START, StateGraph

PINNED = "1.3.5"


def assert_pinned():
    assert importlib.metadata.version("langgraph") == PINNED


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
    """The graph from issue #9002: a fails into handler h, b fails once."""

    def a(state):
        calls["a"] += 1
        raise ValueError("a failed")

    def h(state):
        calls["h"] += 1
        return {"log": [f"h#{calls['h']}"]}

    def b(state):
        calls["b"] += 1
        if calls["b"] == 1:
            raise RuntimeError("b transient failure")
        return {"log": ["b ok"]}

    g = StateGraph(LogState)
    g.add_node("a", a, error_handler=h)
    g.add_node("b", b)
    g.add_edge(START, "a")
    g.add_edge(START, "b")
    g.add_edge("a", END)
    g.add_edge("b", END)
    return g.compile(checkpointer=checkpointer)
