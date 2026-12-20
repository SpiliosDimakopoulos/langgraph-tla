"""Fault-injecting proxy around any checkpoint saver. Not a subclass: every
attribute is delegated, `__class__` is forwarded so isinstance checks pass."""
from __future__ import annotations

import threading
from dataclasses import dataclass, field
from typing import Any, Callable


class Injected(OSError):
    pass


@dataclass(frozen=True)
class Fault:
    kind: str  # fail | crash | ack_lost
    method: str  # put | put_writes | get_tuple
    pred: str  # any | chan:<name> | node:<token>
    nth: int = 0

    def matches(self, method: str, writes) -> bool:
        if method != self.method:
            return False
        if self.pred == "any" or writes is None:
            return self.pred == "any"
        kind, _, arg = self.pred.partition(":")
        if kind == "chan":
            return any(c == arg for c, _ in writes)
        if kind == "node":
            return arg in _strings(writes)
        raise ValueError(self.pred)


def _strings(obj, out=None) -> set:
    out = set() if out is None else out
    if isinstance(obj, str):
        out.add(obj)
    elif isinstance(obj, dict):
        for k, v in obj.items():
            _strings(k, out)
            _strings(v, out)
    elif isinstance(obj, (list, tuple, set)):
        for v in obj:
            _strings(v, out)
    elif hasattr(obj, "arg") and hasattr(obj, "node"):  # Send
        _strings(obj.arg, out)
    elif isinstance(obj, BaseException):
        _strings(list(obj.args), out)
    elif hasattr(obj, "value") and hasattr(obj, "id"):  # Interrupt
        _strings(obj.value, out)
    return out


@dataclass
class FaultState:
    """Shared by a proxy and its with_allowlist clones."""

    fault: Fault | None = None
    on_event: Callable[[tuple], None] | None = None
    seen: int = 0
    fired: bool = False
    crashed: bool = False
    raised: list = field(default_factory=list)
    lock: threading.Lock = field(default_factory=threading.Lock)

    def before(self, method: str, writes) -> str | None:
        """Returns None, or 'ack_lost' if the call must be applied then raise."""
        with self.lock:
            if self.crashed:
                raise self._exc(f"crashed: {method}")
            f = self.fault
            if f is None or self.fired or not f.matches(method, writes):
                return None
            self.seen += 1
            if self.seen - 1 != f.nth:
                return None
            self.fired = True
            if f.kind == "crash":
                self.crashed = True
            if f.kind == "ack_lost":
                return "ack_lost"
            raise self._exc(f"{f.kind}: {method}")

    def _exc(self, msg: str) -> Injected:
        e = Injected(msg)
        self.raised.append(e)
        return e

    def applied(self, method: str, config, writes, task_id, ckpt_id=None) -> None:
        if self.on_event is not None:
            conf = (config or {}).get("configurable", {})
            ns = conf.get("checkpoint_ns", "")
            self.on_event(("saved", method, ns, task_id, writes, ckpt_id or conf.get("checkpoint_id")))


_NAMES = {"aput": "put", "aput_writes": "put_writes", "aget_tuple": "get_tuple"}


class FaultProxy:
    def __init__(self, inner: Any, state: FaultState) -> None:
        self._inner = inner
        self._st = state

    @property
    def __class__(self):  # noqa: D105
        return type(self._inner)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    def with_allowlist(self, allowlist):
        return FaultProxy(self._inner.with_allowlist(allowlist), self._st)

    # sync
    def get_tuple(self, config):
        mode = self._st.before("get_tuple", None)
        out = self._inner.get_tuple(config)
        if mode:
            raise self._st._exc("ack_lost: get_tuple")
        return out

    def put(self, config, checkpoint, metadata, new_versions):
        mode = self._st.before("put", None)
        out = self._inner.put(config, checkpoint, metadata, new_versions)
        self._st.applied("put", config, None, None, checkpoint["id"])
        if mode:
            raise self._st._exc("ack_lost: put")
        return out

    def put_writes(self, config, writes, task_id, task_path=""):
        mode = self._st.before("put_writes", writes)
        self._inner.put_writes(config, writes, task_id, task_path)
        self._st.applied("put_writes", config, writes, task_id)
        if mode:
            raise self._st._exc("ack_lost: put_writes")

    # async
    async def aget_tuple(self, config):
        mode = self._st.before("get_tuple", None)
        out = await self._inner.aget_tuple(config)
        if mode:
            raise self._st._exc("ack_lost: get_tuple")
        return out

    async def aput(self, config, checkpoint, metadata, new_versions):
        mode = self._st.before("put", None)
        out = await self._inner.aput(config, checkpoint, metadata, new_versions)
        self._st.applied("put", config, None, None, checkpoint["id"])
        if mode:
            raise self._st._exc("ack_lost: put")
        return out

    async def aput_writes(self, config, writes, task_id, task_path=""):
        mode = self._st.before("put_writes", writes)
        await self._inner.aput_writes(config, writes, task_id, task_path)
        self._st.applied("put_writes", config, writes, task_id)
        if mode:
            raise self._st._exc("ack_lost: put_writes")
