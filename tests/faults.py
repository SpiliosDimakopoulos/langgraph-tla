"""Savers that fail a chosen put_writes call."""
import operator
from typing import Annotated

from typing_extensions import TypedDict

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END, START, StateGraph


class WriteFailed(OSError):
    pass


class FailWritesSaver(InMemorySaver):
    """put_writes raises once for the first write that touches channel."""

    def __init__(self, channel):
        super().__init__()
        self.channel = channel
        self.failed = 0

    def put_writes(self, config, writes, task_id, task_path=""):
        if self.failed == 0 and any(c == self.channel for c, _ in writes):
            self.failed += 1
            raise WriteFailed(f"put_writes failed for {self.channel}")
        return super().put_writes(config, writes, task_id, task_path)

    async def aput_writes(self, config, writes, task_id, task_path=""):
        return self.put_writes(config, writes, task_id, task_path)


class HState(TypedDict):
    log: Annotated[list, operator.add]


def failing_with_handler(calls, checkpointer):
    """a fails into handler h; nothing else."""

    def a(state):
        calls["a"] += 1
        raise ValueError("a failed")

    def h(state):
        calls["h"] += 1
        return {"log": [f"h#{calls['h']}"]}

    g = StateGraph(HState)
    g.add_node("a", a, error_handler=h)
    g.add_edge(START, "a")
    g.add_edge("a", END)
    return g.compile(checkpointer=checkpointer)
