"""Saving node a's writes fails; two steps later node c raises. The caller sees
only c's ValueError. The OSError is never raised, not on this call and not on
the resume, with durability "sync" and "async". langgraph 1.3.5."""
import operator
from typing import Annotated

from typing_extensions import TypedDict

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END, START, StateGraph


class S(TypedDict):
    log: Annotated[list, operator.add]


class Saver(InMemorySaver):
    errors = 0

    def put_writes(self, config, writes, task_id, task_path=""):
        if not self.errors and any(v == ["a"] for _, v in writes):
            self.errors += 1
            raise OSError("put_writes failed for a")
        return super().put_writes(config, writes, task_id, task_path)


calls = []


def node(name):
    def fn(state):
        calls.append(name)
        if name == "c" and calls.count("c") == 1:
            raise ValueError("c failed")
        return {"log": [name]}

    return fn


g = StateGraph(S)
for name in "abc":
    g.add_node(name, node(name))
g.add_edge(START, "a")
g.add_edge("a", "b")
g.add_edge("b", "c")
g.add_edge("c", END)
cfg = {"configurable": {"thread_id": "1"}}

for durability in ("sync", "async"):
    calls.clear()
    saver = Saver()
    graph = g.compile(checkpointer=saver)
    seen = []
    for inp in ({"log": []}, None):
        try:
            graph.invoke(inp, cfg, durability=durability)
            seen.append(None)
        except Exception as e:  # noqa: BLE001
            seen.append(repr(e))
    print(durability, "| saver errors raised:", saver.errors, "| caller saw:", seen, "| nodes:", calls)
