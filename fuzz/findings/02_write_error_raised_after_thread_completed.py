"""durability="sync": saving node a's writes fails, the run goes on through b
and c, saves every checkpoint, and only then raises. The caller gets an error
for a thread that is complete and intact; retrying the input runs it all again.
langgraph 1.3.5."""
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
        if not self.failed and any(v == ["a"] for _, v in writes):
            self.failed = True
            raise OSError("put_writes failed for a")
        return super().put_writes(config, writes, task_id, task_path)

    async def aput_writes(self, config, writes, task_id, task_path=""):
        return self.put_writes(config, writes, task_id, task_path)


calls = []
g = StateGraph(S)
for name in "abc":
    g.add_node(name, lambda s, name=name: calls.append(name) or {"log": [name]})
g.add_edge(START, "a")
g.add_edge("a", "b")
g.add_edge("b", "c")
g.add_edge("c", END)
graph = g.compile(checkpointer=Saver())
cfg = {"configurable": {"thread_id": "1"}}

for mode in ("invoke", "ainvoke"):
    calls.clear()
    graph.checkpointer = Saver()
    try:
        if mode == "invoke":
            graph.invoke({"log": []}, cfg, durability="sync")
        else:
            asyncio.run(graph.ainvoke({"log": []}, cfg, durability="sync"))
    except OSError as e:
        print(mode, "raised:", e)
    st = graph.get_state(cfg)
    print("  nodes run after the failed write:", calls[1:])
    print("  thread complete:", not st.tasks, "| step:", st.metadata["step"], "| values:", st.values)
