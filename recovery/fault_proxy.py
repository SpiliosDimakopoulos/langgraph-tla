"""A proxy that crashes or fails a chosen call of any BaseCheckpointSaver."""

from __future__ import annotations

import functools
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from typing import Any

from langgraph.checkpoint.base import BaseCheckpointSaver, CheckpointTuple

OPS = ("get_tuple", "put", "put_writes", "delete_thread", "delete_for_runs")
OPS += ("copy_thread", "prune", "get_transcript", "get_delta_channel_history")


class SimulatedCrash(Exception):
    """The process holding the saver is dead; every later call raises this."""


class WriteFailed(OSError):
    """One saver call failed; the process and the saver live on."""


@dataclass
class Fault:
    """Which call to hit: the n-th call of `method`, before or after it runs."""

    method: str  # "put" or "put_writes", the same for sync and async
    occurrence: int = 0
    when: str = "before"  # "after": the store took the call, the caller got no answer
    kind: str = "crash"  # "fail": raise WriteFailed once and go on
    seen: int = 0


class FaultProxy(BaseCheckpointSaver):
    """Delegate every saver method to `inner`, sync and async, and inject one fault."""

    def __init__(self, inner: BaseCheckpointSaver) -> None:
        super().__init__(serde=inner.serde)
        self.inner = inner
        self.state: dict[str, Any] = {"fault": None, "dead": False}  # shared by copies

    def arm(self, fault: Fault) -> None:
        self.state["fault"] = fault

    def _hit(self, op: str, when: str) -> None:
        fault: Fault | None = self.state["fault"]
        if self.state["dead"]:
            raise SimulatedCrash(f"{op}: process already dead")
        if fault is None or fault.method != op or fault.when != when:
            return
        fault.seen += 1
        if fault.seen - 1 != fault.occurrence:
            return
        self.state["fault"] = None
        if fault.kind == "fail":
            raise WriteFailed(f"{op} #{fault.occurrence} failed ({when})")
        self.state["dead"] = True
        raise SimulatedCrash(f"crash {when} {op} #{fault.occurrence}")

    def list(self, config: Any, **kwargs: Any) -> Iterator[CheckpointTuple]:
        self._hit("list", "before")
        yield from self.inner.list(config, **kwargs)

    async def alist(self, config: Any, **kwargs: Any) -> AsyncIterator[CheckpointTuple]:
        self._hit("list", "before")
        async for item in self.inner.alist(config, **kwargs):
            yield item

    def get_next_version(self, current: Any, channel: None) -> Any:
        return self.inner.get_next_version(current, channel)

    @property
    def config_specs(self) -> list:
        return self.inner.config_specs


def _delegate(op: str) -> None:
    # wraps keeps the signature: the runtime inspects put_writes for task_path.
    @functools.wraps(getattr(BaseCheckpointSaver, op))
    def sync(self: FaultProxy, *args: Any, **kwargs: Any) -> Any:
        self._hit(op, "before")
        result = getattr(self.inner, op)(*args, **kwargs)
        self._hit(op, "after")
        return result

    @functools.wraps(getattr(BaseCheckpointSaver, "a" + op))
    async def aio(self: FaultProxy, *args: Any, **kwargs: Any) -> Any:
        self._hit(op, "before")
        result = await getattr(self.inner, "a" + op)(*args, **kwargs)
        self._hit(op, "after")
        return result

    setattr(FaultProxy, op, sync)
    setattr(FaultProxy, "a" + op, aio)


for _op in OPS:
    _delegate(_op)
