"""A failed (or crashed) checkpoint put leaves a thread that get_state() reports
as finished: next == () and values already contain the step's output, while
invoke(None) still has two nodes to run. langgraph 1.3.5."""
import operator
from typing import Annotated

from typing_extensions import TypedDict

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END, START, StateGraph


class S(TypedDict):
    log: Annotated[list, operator.add]


class Saver(InMemorySaver):
    failed = False

    def put(self, config, checkpoint, metadata, new_versions):
        if metadata.get("step") == 1 and not self.failed:  # the save after node a
            self.failed = True
            raise OSError("put failed")
        return super().put(config, checkpoint, metadata, new_versions)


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

# Under durability="async" node b may start before the failed put is seen, or not:
# which nodes ran is timing, so that run prints only what does not depend on it.
for durability in ("sync", "async"):
    calls.clear()
    ran = (lambda: calls) if durability == "sync" else (lambda: "(timing)")
    graph.checkpointer = Saver()
    try:
        graph.invoke({"log": []}, cfg, durability=durability)
    except OSError as e:
        print(durability, "invoke raised:", e)
    st = graph.get_state(cfg)
    print("  next:", st.next, "| values:", st.values, "| tasks:", [t.name for t in st.tasks])
    print("  looks finished:", not st.next, "| nodes run so far:", ran())
    graph.invoke(None, cfg, durability=durability)
    print("  after invoke(None):", graph.get_state(cfg).values, "| nodes run:", ran())
