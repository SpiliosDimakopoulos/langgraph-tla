import time
from collections import Counter
from typing import TypedDict

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END, START, StateGraph

runs = Counter()


class State(TypedDict, total=False):
    a: int
    b: int


def flaky(state: State) -> dict:
    runs["flaky"] += 1
    time.sleep(0.01)  # `slow` has started by now
    if runs["flaky"] == 1:
        raise RuntimeError("transient failure")
    return {"a": 1}


def slow(state: State) -> dict:
    runs["slow"] += 1
    time.sleep(0.05)  # still running when `flaky` fails
    return {"b": 1}


builder = StateGraph(State)
builder.add_node("flaky", flaky)
builder.add_node("slow", slow)
builder.add_edge(START, "flaky")
builder.add_edge(START, "slow")
builder.add_edge(["flaky", "slow"], END)
graph = builder.compile(checkpointer=InMemorySaver())

for durability in ("sync", "async", "exit"):
    runs.clear()
    config = {"configurable": {"thread_id": durability}}
    try:
        graph.invoke({}, config, durability=durability)
    except RuntimeError:
        pass
    saved = [channel for _, channel, _ in graph.checkpointer.get_tuple(config).pending_writes]
    print(f"{durability}: saved {saved}; resumed {graph.invoke(None, config, durability=durability)}; runs {dict(runs)}")
