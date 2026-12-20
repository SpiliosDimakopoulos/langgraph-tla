"""RedisSaver gives a pydantic model in graph state back as a plain dict. Its serializer
stores the model as an lc constructor envelope and, on read, revives that envelope only
when the class is in allowed_json_modules; otherwise the envelope dict itself is
returned, with no warning. The node after a pause then reads state["item"].x and fails.
allowed_msgpack_modules, the allowlist the other savers use, has no effect. A
NamedTuple comes back as a list the same way. InMemorySaver returns both types (an
unregistered type logs a warning).

Run against redis:  REDIS_URL=redis://localhost:6379
langgraph-checkpoint-redis 0.7.0, langgraph 1.3.5, langgraph-checkpoint 4.4.1, pydantic 2.
Prints what the .txt next to it holds.
"""
import logging
import os
from typing import NamedTuple, TypedDict
from uuid import uuid4

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.checkpoint.redis import RedisSaver
from langgraph.graph import END, START, StateGraph
from pydantic import BaseModel

URL = os.environ["REDIS_URL"]
logging.disable(logging.WARNING)  # InMemorySaver's "unregistered type" warning


class Item(BaseModel):
    x: int


class Pair(NamedTuple):
    a: int
    b: int


class State(TypedDict, total=False):
    item: Item
    pair: Pair
    out: int


def make(state):
    return {"item": Item(x=1), "pair": Pair(1, 2)}


def read(state):
    return {"out": state["item"].x + state["pair"].b}


def build(saver):
    g = StateGraph(State)
    g.add_node("make", make)
    g.add_node("read", read)
    g.add_edge(START, "make")
    g.add_edge("make", "read")
    g.add_edge("read", END)
    return g.compile(checkpointer=saver, interrupt_before=["read"])


def run(name, saver):
    graph = build(saver)
    cfg = {"configurable": {"thread_id": uuid4().hex}}
    graph.invoke({}, cfg)  # pauses before read; the state is now in the saver
    values = graph.get_state(cfg).values
    print(f"{name:13} item={values['item']!r} pair={values['pair']!r}")
    try:
        print(f"{name:13} resumed out={graph.invoke(None, cfg)['out']}")
    except Exception as e:
        print(f"{name:13} resumed {type(e).__name__}: {e}")


run("InMemorySaver", InMemorySaver())
with RedisSaver.from_conn_string(URL) as saver:
    saver.setup()
    run("RedisSaver", saver)
