"""Node b raises and has an error_handler. The handler's writes are stored, then
the process dies (every later saver call fails); a new process resumes the
thread from the same store. The handler runs again. langgraph 1.3.5."""
import operator
from typing import Annotated

from typing_extensions import TypedDict

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END, START, StateGraph


class S(TypedDict):
    log: Annotated[list, operator.add]


class Saver(InMemorySaver):
    dead = False

    def put_writes(self, config, writes, task_id, task_path=""):
        if self.dead:
            raise OSError("process died")
        super().put_writes(config, writes, task_id, task_path)
        if any(v == ["handled"] for _, v in writes):
            self.stored = self.dead = True  # stored, then the process dies
            raise OSError("process died")

    def put(self, config, checkpoint, metadata, new_versions):
        if self.dead:
            raise OSError("process died")
        return super().put(config, checkpoint, metadata, new_versions)


calls = []


def b(state):
    calls.append("b")
    raise ValueError("b failed")


g = StateGraph(S)
g.add_node("b", b, error_handler=lambda s: calls.append("handler") or {"log": ["handled"]})
g.add_edge(START, "b")
g.add_edge("b", END)
cfg = {"configurable": {"thread_id": "1"}}

for durability in ("sync", "async"):
    calls.clear()
    saver = Saver()
    try:
        g.compile(checkpointer=saver).invoke({"log": []}, cfg, durability=durability)
    except OSError as e:
        print(durability, "first process:", e, "| handler write stored:", saver.stored, "| calls:", list(calls))
    saver.dead, saver.put_writes = False, super(Saver, saver).put_writes  # new process, same store
    graph = g.compile(checkpointer=saver)
    graph.invoke(None, cfg, durability=durability)
    print("  after resume: calls:", calls, "| values:", graph.get_state(cfg).values)
