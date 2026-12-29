# /// script
# requires-python = ">=3.10"
# dependencies = ["langgraph"]
# ///
"""Three ways a LangGraph run can go wrong when one save fails, on the langgraph you have installed.

In each case one store call raises OSError, once; all others work. The last line of each case
says whether this version still does it.
"""
import operator
import threading
from importlib.metadata import version
from inspect import signature
from typing import Annotated

from typing_extensions import TypedDict

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END, START, StateGraph


class State(TypedDict):
    log: Annotated[list, operator.add]


class Store(InMemorySaver):
    """Fails the first put / put_writes that `when` accepts."""

    def __init__(self, method, when):
        super().__init__()
        self.method, self.when, self.fault = method, when, threading.Event()

    @property
    def failed(self):
        return self.fault.is_set()

    def check(self, method, arg):
        if method == self.method and not self.failed and self.when(arg):
            self.fault.set()
            raise OSError("store unavailable")

    def put(self, config, checkpoint, metadata, new_versions):
        self.check("put", metadata)
        return super().put(config, checkpoint, metadata, new_versions)

    def put_writes(self, config, writes, task_id, task_path=""):
        self.check("put_writes", writes)
        return super().put_writes(config, writes, task_id, task_path)


CFG = {"configurable": {"thread_id": "1"}}


def call(graph, value):
    try:
        graph.invoke(value, CFG, durability="sync")
        return "nothing"
    except Exception as e:
        return repr(e)


def looks_finished():
    ran = []
    g = StateGraph(State)
    for name in ("plan", "pay", "notify"):
        g.add_node(name, lambda s, name=name: ran.append(name) or {"log": [name]})
    g.add_edge(START, "plan")
    g.add_edge("plan", "pay")
    g.add_edge("pay", "notify")
    g.add_edge("notify", END)
    store = Store("put", lambda m: m.get("step") == 1)
    graph = g.compile(checkpointer=store)
    print("  plan -> pay -> notify; saving the checkpoint after plan fails")
    print("  raised:", call(graph, {"log": []}))
    state = graph.get_state(CFG)
    print("  nodes that ran:", ran, "| get_state().next:", state.next)
    print("  get_state().tasks:", [t.name for t in state.tasks])
    call(graph, None)
    print("  nodes that ran after a resume:", ran)
    return store.failed and state.next == () and bool(state.tasks) and ran == ["plan", "pay", "notify"]


def handler_without_record():
    if "error_handler" not in signature(StateGraph.add_node).parameters:
        print("  this version has no error_handler")
        return False
    ran = []
    store = Store("put_writes", lambda w: any(c == "__error_source_node__" for c, _ in w))

    def pay(state):
        ran.append("pay")
        raise ValueError("card declined")

    def handler(state):
        ran.append("handler")
        return {"log": ["handled"]}

    g = StateGraph(State)
    g.add_node("pay", pay, error_handler=handler)
    g.add_edge(START, "pay")
    g.add_edge("pay", END)
    graph = g.compile(checkpointer=store)
    print("  pay raises and has an error_handler; saving the record of its error fails")
    print("  raised:", call(graph, {"log": []}))
    saved = graph.get_state(CFG).values.get("log")
    print("  ran:", ran, "| saved state:", saved)
    return store.failed and ran == ["pay", "handler"] and saved == ["handled"]


def output_lost():
    ran = []

    def pay(state):
        ran.append("pay")
        return {"log": ["paid"]}

    def notify(state):
        store.fault.wait(5)  # raise only after the save of pay's output was tried
        ran.append("notify")
        if ran.count("notify") == 1:
            raise ValueError("mail server down")
        return {"log": ["notified"]}

    g = StateGraph(State)
    for name, fn in (("pay", pay), ("notify", notify)):
        g.add_node(name, fn)
        g.add_edge(START, name)
        g.add_edge(name, END)
    store = Store("put_writes", lambda w: any(v == ["paid"] for _, v in w))
    graph = g.compile(checkpointer=store)
    print("  pay and notify run in the same step; notify raises, and saving pay's output fails")
    first = call(graph, {"log": []})
    print("  raised:", first)
    failed, before = store.failed, ran.count("pay")
    call(graph, None)
    print("  pay ran", before, "time before the resume,", ran.count("pay"), "times after it")
    return failed and "mail server down" in first and "OSError" not in first and (before, ran.count("pay")) == (1, 2)


CASES = (
    (10248, "A run that is not finished looks finished", looks_finished),
    (10246, "The error handler runs although the error was not saved", handler_without_record),
    (10249, "A node's output is lost and the error does not say so", output_lost),
)

if __name__ == "__main__":
    print("langgraph", version("langgraph"), "| langgraph-checkpoint", version("langgraph-checkpoint"))
    for issue, title, case in CASES:
        print(f"\n#{issue} {title}")
        print("  happens here:", "yes" if case() else "no")
