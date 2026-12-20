import operator
import traceback
from typing import Annotated, TypedDict

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.errors import InvalidUpdateError
from langgraph.graph import START, StateGraph


class State(TypedDict):
    docs: Annotated[list[str], operator.add]
    note: str


def write_a(state: State) -> State:
    return {"docs": ["x"], "note": "from-a"}


def write_b(state: State) -> State:
    return {"docs": ["x"], "note": "from-b"}


for durability in ("sync", "exit"):
    saver = InMemorySaver()
    builder = StateGraph(State)
    builder.add_node("write_a", write_a)
    builder.add_node("write_b", write_b)
    builder.add_edge(START, "write_a")
    builder.add_edge(START, "write_b")
    graph = builder.compile(checkpointer=saver)
    config = {"configurable": {"thread_id": durability}}

    try:
        graph.invoke({"docs": []}, config, durability=durability)
    except InvalidUpdateError:
        print(durability, "first run: InvalidUpdateError")
        if durability == "exit":
            traceback.print_exc()

    saved = saver.get_tuple(config)
    docs = None if saved is None else saved.checkpoint["channel_values"].get("docs")
    print(durability, "saved docs:", docs)

    try:
        result = graph.invoke(None, config, durability=durability)
        print(durability, "next run:", result)
    except InvalidUpdateError:
        print(durability, "next run: InvalidUpdateError")
