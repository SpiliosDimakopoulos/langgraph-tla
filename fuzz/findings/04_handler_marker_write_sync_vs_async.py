"""Node b raises and has an error_handler; saving its error marker fails once.
invoke: the handler runs anyway, the thread completes, then OSError is raised.
ainvoke: OSError is raised before the handler; b runs again on resume.
Same graph, same fault, durability="sync". langgraph 1.3.5."""
import asyncio
import operator
from typing import Annotated

from typing_extensions import TypedDict

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END, START, StateGraph


class S(TypedDict):
    log: Annotated[list, operator.add]


class Saver(InMemorySaver):
    failed = False

    def put_writes(self, config, writes, task_id, task_path=""):
        if not self.failed and any(c == "__error_source_node__" for c, _ in writes):
            self.failed = True
            raise OSError("put_writes failed for the error marker")
        return super().put_writes(config, writes, task_id, task_path)

    async def aput_writes(self, config, writes, task_id, task_path=""):
        return self.put_writes(config, writes, task_id, task_path)


calls = []


def b(state):
    calls.append("b")
    raise ValueError("b failed")


g = StateGraph(S)
g.add_node("b", b, error_handler=lambda s: calls.append("handler") or {"log": ["handled"]})
g.add_edge(START, "b")
g.add_edge("b", END)
cfg = {"configurable": {"thread_id": "1"}}

for mode in ("invoke", "ainvoke"):
    calls.clear()
    graph = g.compile(checkpointer=Saver())
    run = (lambda i: graph.invoke(i, cfg, durability="sync")) if mode == "invoke" else (
        lambda i: asyncio.run(graph.ainvoke(i, cfg, durability="sync")))
    try:
        run({"log": []})
    except OSError as e:
        print(mode, "raised:", e)
    st = graph.get_state(cfg)
    print("  after first call: complete =", not st.tasks, "| calls:", list(calls))
    if st.tasks:
        run(None)
        print("  after resume: calls:", calls, "| values:", graph.get_state(cfg).values)
