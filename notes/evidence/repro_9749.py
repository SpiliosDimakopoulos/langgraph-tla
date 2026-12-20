from typing import TypedDict

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.func import task
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, RetryPolicy, interrupt

recorded: list[str] = []


@task
def allocate() -> str:
    allocated = f"id-{len(recorded)}"
    recorded.append(allocated)
    return allocated


attempts = 0


class State(TypedDict):
    value: str


def node(state: State) -> dict:
    global attempts
    allocated = allocate().result()
    attempts += 1
    if attempts == 1:
        raise RuntimeError("retry")
    interrupt(allocated)
    return {"value": allocated}


graph = (
    StateGraph(State)
    .add_node(
        "node",
        node,
        retry_policy=RetryPolicy(
            max_attempts=2,
            initial_interval=0,
            jitter=False,
            retry_on=RuntimeError,
        ),
    )
    .add_edge(START, "node")
    .add_edge("node", END)
    .compile(checkpointer=InMemorySaver())
)
config = {"configurable": {"thread_id": "retry-task-counters"}}

paused = graph.invoke({"value": ""}, config)
print("calls", recorded)
print("interrupt", paused["__interrupt__"][0].value)

resumed = graph.invoke(Command(resume=True), config)
print("resumed", resumed["value"])
print("calls after resume", recorded)
