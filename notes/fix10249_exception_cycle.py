"""Which exceptions a caller can reach when put_writes fails and a node raises (#10249).

On 1.3.5 only the node's error. With the branch proposed in #10249 (commit e5fbc0c0)
the write error is attached as __context__, but under invoke the two errors point at
each other: __exit__ runs while the node error is being handled, so task.result()
raising inside it already sets the write error's __context__ to the node error.
Code that follows __context__ until None does not end.
"""
import asyncio
import operator
import time
from typing import Annotated, TypedDict
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import START, StateGraph


class S(TypedDict):
    log: Annotated[list, operator.add]


class Saver(InMemorySaver):
    def put_writes(self, config, writes, task_id, task_path=""):
        if any(c == "log" and v == ["a"] for c, v in writes):
            raise OSError("put_writes failed")
        return super().put_writes(config, writes, task_id, task_path)


def a(s):
    return {"log": ["a"]}


def b(s):
    time.sleep(0.1)  # a has finished and its write has failed
    raise ValueError("b failed")


def walk(e):
    out, seen = [], set()
    while e is not None:
        if id(e) in seen:
            return out + ["CYCLE"]
        seen.add(id(e))
        out.append(type(e).__name__)
        e = e.__cause__ or e.__context__
    return out


def build(same_step):
    g = StateGraph(S)
    g.add_node("a", a)
    g.add_node("b", b)
    g.add_edge(START, "a")
    g.add_edge(START if same_step else "a", "b")
    return g.compile(checkpointer=Saver())


for same_step in (True, False):
    for entry in ("invoke", "ainvoke"):
        graph, cfg = build(same_step), {"configurable": {"thread_id": "t"}}
        try:
            if entry == "invoke":
                graph.invoke({"log": []}, cfg, durability="sync")
            else:
                asyncio.run(graph.ainvoke({"log": []}, cfg, durability="sync"))
        except ValueError as e:
            print("same step " if same_step else "later step", entry, walk(e))
        else:
            raise AssertionError("the run did not fail")
