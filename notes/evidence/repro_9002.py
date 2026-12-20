import operator
from typing import Annotated
from typing_extensions import TypedDict
from langgraph.graph import StateGraph, START, END
from langgraph.checkpoint.memory import InMemorySaver

class State(TypedDict):
    log: Annotated[list, operator.add]

calls = {"a": 0, "h": 0, "b": 0}

def a(state):
    calls["a"] += 1
    raise ValueError("a failed")

def h(state):
    calls["h"] += 1
    print(f"handler side effect #{calls['h']}")  # imagine a refund or an alert here
    return {"log": [f"h#{calls['h']}"]}

def b(state):
    calls["b"] += 1
    if calls["b"] == 1:
        raise RuntimeError("b transient failure")
    return {"log": ["b ok"]}

g = StateGraph(State)
g.add_node("a", a, error_handler=h)
g.add_node("b", b)
g.add_edge(START, "a")
g.add_edge(START, "b")
g.add_edge("a", END)
g.add_edge("b", END)
graph = g.compile(checkpointer=InMemorySaver())
cfg = {"configurable": {"thread_id": "t1"}}

try:
    graph.invoke({"log": []}, cfg)
except Exception as e:
    print("run1 raised:", type(e).__name__, e, calls)

pw = graph.checkpointer.get_tuple(cfg).pending_writes
print("pending writes:", [(t[:8], c, v) for t, c, v in pw])

print("retry:", graph.invoke(None, cfg), calls)
