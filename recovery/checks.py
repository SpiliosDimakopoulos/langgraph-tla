"""Crash-consistency checks for checkpointers, saver half: no graph is run."""

from __future__ import annotations

import asyncio
import copy
import functools
import threading
import traceback
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass, field
from typing import Any
from uuid import uuid4

from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.checkpoint.conformance.initializer import RegisteredCheckpointer
from langgraph.checkpoint.conformance.report import (
    CapabilityReport,
    CapabilityResult,
    ProgressCallbacks,
)
from langgraph.checkpoint.conformance.test_utils import (
    generate_checkpoint,
    generate_config,
    generate_metadata,
)

from .fault_proxy import OPS, Fault, FaultProxy, SimulatedCrash

# Opens the store the way a restarted process would.
Reopen = Callable[[], AbstractAsyncContextManager[Any]]


class _SyncAsAsync:
    """Run the checks against the sync API: `aput` becomes `put` in a thread."""

    def __init__(self, saver: BaseCheckpointSaver) -> None:
        self._saver = saver

    def __getattr__(self, name: str) -> Any:
        if name in {"a" + op for op in OPS}:
            return functools.partial(asyncio.to_thread, getattr(self._saver, name[1:]))
        return getattr(self._saver, name)

    async def alist(self, config: Any, **kwargs: Any) -> AsyncIterator[Any]:
        for item in await asyncio.to_thread(lambda: list(self._saver.list(config, **kwargs))):
            yield item


async def _put(saver: Any, tid: str, parent: Any = None, **values: Any) -> Any:
    """Put one checkpoint on thread `tid` and return the stored config.

    Every channel gets a new version: 1 on the first checkpoint, 2 on a child.
    """
    version = 1 if parent is None else 2
    cp = generate_checkpoint(
        channel_values=values, channel_versions=dict.fromkeys(values, version)
    )
    config = generate_config(tid)
    if parent is not None:
        config["configurable"]["checkpoint_id"] = parent["configurable"][
            "checkpoint_id"
        ]
    return await saver.aput(config, cp, generate_metadata(), cp["channel_versions"])


class NotApplicable(Exception):
    """The saver did not behave as the check presupposes; counted as skipped."""


async def _raises(exc: type[Exception], call: Any) -> None:
    try:
        await call
    except exc:
        return
    raise NotApplicable(f"the call did not raise {exc.__name__}")


async def test_recovery_put_visible_to_new_instance(saver: Any, reopen: Reopen) -> None:
    """A put that returned is the latest checkpoint for a process started later."""
    tid = str(uuid4())
    stored = await _put(saver, tid, a="v1")
    saver.arm(Fault("put"))
    await _raises(SimulatedCrash, _put(saver, tid, stored, a="v2"))
    await _raises(SimulatedCrash, saver.aget_tuple(stored))
    async with reopen() as fresh:
        tup = await fresh.aget_tuple(generate_config(tid))
        assert tup is not None, "acknowledged checkpoint not visible to a new instance"
        assert tup.checkpoint["id"] == stored["configurable"]["checkpoint_id"]
        assert tup.checkpoint["channel_values"] == {"a": "v1"}


async def test_recovery_put_writes_visible_to_new_instance(
    saver: Any, reopen: Reopen
) -> None:
    """Acknowledged writes are pending for a new instance; the cut write is not."""
    stored = await _put(saver, str(uuid4()))
    await saver.aput_writes(stored, [("ch", "kept")], "task-1")
    saver.arm(Fault("put_writes"))
    await _raises(SimulatedCrash, saver.aput_writes(stored, [("ch", "lost")], "task-2"))
    async with reopen() as fresh:
        tup = await fresh.aget_tuple(stored)
        assert tup is not None
        assert tup.pending_writes == [("task-1", "ch", "kept")], (
            f"{tup.pending_writes!r}"
        )


async def test_recovery_put_writes_retry_after_lost_ack(
    saver: Any, reopen: Reopen
) -> None:
    """The store took the writes, the caller never heard; a resend adds nothing."""
    stored = await _put(saver, str(uuid4()))
    writes = [("ch1", "v1"), ("ch2", "v2")]
    saver.arm(Fault("put_writes", when="after"))
    await _raises(SimulatedCrash, saver.aput_writes(stored, writes, "task-1"))
    async with reopen() as fresh:
        before = await fresh.aget_tuple(stored)
        assert before is not None and len(before.pending_writes or []) == 2, (
            f"writes the store took are gone: {before and before.pending_writes!r}"
        )
        await fresh.aput_writes(stored, writes, "task-1")
        tup = await fresh.aget_tuple(stored)
        assert tup is not None
        assert sorted(tup.pending_writes or []) == [("task-1", c, v) for c, v in writes]


async def test_recovery_put_retry_after_lost_ack(saver: Any, reopen: Reopen) -> None:
    """The store took a put, the caller never heard: it is the latest; a resend adds no copy."""
    tid = str(uuid4())
    stored = await _put(saver, tid, a="v1")
    first = stored["configurable"]["checkpoint_id"]
    cp = generate_checkpoint(channel_values={"a": "v2"}, channel_versions={"a": 2})
    config = generate_config(tid)
    config["configurable"]["checkpoint_id"] = first
    args = (config, cp, generate_metadata(), cp["channel_versions"])
    saver.arm(Fault("put", when="after"))
    await _raises(SimulatedCrash, saver.aput(*copy.deepcopy(args)))
    async with reopen() as fresh:
        tup = await fresh.aget_tuple(generate_config(tid))
        assert tup is not None and tup.checkpoint["id"] == cp["id"], (
            f"checkpoint the store took is not the latest: {tup and tup.checkpoint['id']!r}"
        )
        assert tup.checkpoint["channel_values"] == {"a": "v2"}, (
            f"checkpoint the store took lost its values: {tup.checkpoint['channel_values']!r}"
        )
        await fresh.aput(*copy.deepcopy(args))
        tup = await fresh.aget_tuple(generate_config(tid))
        assert tup is not None and tup.checkpoint["id"] == cp["id"], (
            f"latest after resend: {tup and tup.checkpoint['id']!r}, sent {cp['id']!r}"
        )
        assert tup.checkpoint["channel_values"] == {"a": "v2"}
        ids = [t.checkpoint["id"] async for t in fresh.alist(generate_config(tid))]
        assert sorted(ids) == sorted([cp["id"], first]), f"checkpoints after resend: {ids!r}"


async def test_recovery_failed_put_writes_leaves_nothing(
    saver: Any, reopen: Reopen
) -> None:
    """A put_writes that raised on its second value stored none of the batch."""
    stored = await _put(saver, str(uuid4()))
    batch = [("ch1", "ok"), ("ch2", threading.Lock())]  # a lock does not serialize
    await _raises(Exception, saver.aput_writes(stored, batch, "task-1"))
    async with reopen() as fresh:
        tup = await fresh.aget_tuple(stored)
        assert tup is not None
        assert not tup.pending_writes, f"partial batch stored: {tup.pending_writes!r}"


async def test_recovery_failed_put_leaves_latest(saver: Any, reopen: Reopen) -> None:
    """A put that raised left the previous checkpoint as the latest one."""
    tid = str(uuid4())
    stored = await _put(saver, tid, a="v1")
    await _raises(Exception, _put(saver, tid, stored, a="v2", b=threading.Lock()))
    async with reopen() as fresh:
        tup = await fresh.aget_tuple(generate_config(tid))
        assert tup is not None
        assert tup.checkpoint["id"] == stored["configurable"]["checkpoint_id"]
        assert tup.checkpoint["channel_values"] == {"a": "v1"}


async def test_recovery_concurrent_put_writes_lose_nothing(
    saver: Any, reopen: Reopen
) -> None:
    """Every put_writes that returned, of 16 running at once, is pending afterwards."""
    stored = await _put(saver, str(uuid4()))
    tasks = [f"task-{i}" for i in range(16)]
    calls = [saver.aput_writes(stored, [("ch", t), ("ch2", t)], t) for t in tasks]
    done = await asyncio.gather(*calls, return_exceptions=True)
    acked = {(t, c, t) for t, r in zip(tasks, done) if r is None for c in ("ch", "ch2")}
    assert acked, f"no put_writes returned: {done[0]!r}"
    async with reopen() as fresh:
        tup = await fresh.aget_tuple(stored)
        assert tup is not None
        lost = acked - set(tup.pending_writes or [])
        assert not lost, f"{len(lost)} acknowledged writes missing: {sorted(lost)[:3]}"


# Capability -> (tests, needs a second instance on the same store).
RECOVERY_CAPABILITIES: dict[str, tuple[list[Callable[..., Any]], bool]] = {
    "durable_after_crash": (
        [
            test_recovery_put_visible_to_new_instance,
            test_recovery_put_writes_visible_to_new_instance,
        ],
        True,
    ),
    "idempotent_retry": (
        [
            test_recovery_put_retry_after_lost_ack,
            test_recovery_put_writes_retry_after_lost_ack,
        ],
        False,
    ),
    "failed_call_atomic": (
        [
            test_recovery_failed_put_writes_leaves_nothing,
            test_recovery_failed_put_leaves_latest,
        ],
        False,
    ),
    "concurrent_put_writes": (
        [test_recovery_concurrent_put_writes_lose_nothing],
        False,
    ),
}


@dataclass
class RecoveryReport(CapabilityReport):
    """A CapabilityReport whose capabilities are the crash-consistency families."""

    store: str = (
        ""  # "shared", "isolated" or "same object": what two factory calls gave
    )
    probe_missed: bool = False  # declared shared, yet the second call saw nothing
    skipped: dict[str, str] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Return the upstream dict plus the store probe and the skip reasons."""
        extra = {"store": self.store, "probe_missed": self.probe_missed}
        return {**super().to_dict(), **extra, "skipped": self.skipped}

    def print_report(self) -> None:
        """Print one line per family, in the layout of CapabilityReport.print_report."""
        border = "=" * 60
        print(f"\n  {border}\n    Crash consistency: {self.checkpointer_name}")
        print(
            f"    two factory calls: {self.store} store\n  {border}\n"
            "    SAVER GUARANTEES"
        )
        for name, r in self.results.items():
            state = "PASS" if r.passed else "skip" if r.passed is None else "FAIL"
            note = self.skipped.get(name) or (
                f"{r.tests_failed} failed" if r.tests_failed else ""
            )
            print(f"      {state}  {name:24s} {f'({note})' if note else ''}")
        ran = [r for r in self.results.values() if r.detected]
        print(
            f"\n    Result: {sum(r.passed is True for r in ran)}/{len(ran)}"
            f"\n  {border}\n"
        )


async def _store_kind(
    registered: RegisteredCheckpointer, wrap: Callable[[Any], Any]
) -> str:
    """What two live factory calls share: put through one, read through the other."""
    async with registered.create() as first:
        stored = await _put(wrap(first), str(uuid4()))
        # Opened after the write and before the first closes, as recovery does.
        async with registered.create() as second:
            if first is second:
                return "same object"
            return "shared" if await wrap(second).aget_tuple(stored) else "isolated"


async def validate_recovery(
    registered: RegisteredCheckpointer,
    *,
    capabilities: set[str] | None = None,
    progress: ProgressCallbacks | None = None,
    sync: bool = False,
    shared_store: bool | None = None,
) -> RecoveryReport:
    """Run the saver-side crash-consistency checks against a registered checkpointer.

    Args:
        registered: A RegisteredCheckpointer (from @checkpointer_test decorator).
        capabilities: If given, only run these families of RECOVERY_CAPABILITIES.
        progress: Optional progress callbacks, as for ``validate``.
        sync: Drive the saver through put/put_writes/get_tuple in threads
            instead of aput/aput_writes/aget_tuple.
        shared_store: True states that two factory calls open one store, so
            ``durable_after_crash`` runs and can fail. None probes: a store that
            is isolated, or durable only on close, then skips that family.

    Returns:
        A RecoveryReport with per-family results.
    """
    unknown = (capabilities or set()) - set(RECOVERY_CAPABILITIES)
    if unknown:
        raise ValueError(f"unknown recovery capabilities: {sorted(unknown)}")
    wrap: Callable[[Any], Any] = _SyncAsAsync if sync else (lambda s: s)
    report = RecoveryReport(
        checkpointer_name=registered.name + (" [sync]" if sync else "")
    )
    on_result = progress.on_test_result if progress else None
    async with registered.enter_lifespan():
        report.store = await _store_kind(registered, wrap)
        if shared_store and report.store == "isolated":
            # Declared shared: the probe's miss is a durability failure, not a skip.
            report.store, report.probe_missed = "shared", True
        for cap, (tests, needs_second) in RECOVERY_CAPABILITIES.items():
            if capabilities is not None and cap not in capabilities:
                continue
            if cap in registered.skip_capabilities:
                report.results[cap] = CapabilityResult(tests_skipped=len(tests))
                report.skipped[cap] = "skip_capabilities"
                continue
            if needs_second and report.store != "shared":
                report.results[cap] = CapabilityResult(tests_skipped=len(tests))
                report.skipped[cap] = f"factory yields {report.store} store"
                continue
            if progress and progress.on_capability_start:
                progress.on_capability_start(cap, True)
            result = report.results[cap] = CapabilityResult(detected=True)
            for test_fn in tests:
                # A crash kills the proxy, so each test gets its own saver.
                async with registered.create() as inner:

                    @asynccontextmanager
                    async def reopen(inner: Any = inner) -> AsyncIterator[Any]:
                        if report.store != "shared":
                            yield wrap(inner)  # same handle, the proxy bypassed
                            return
                        async with registered.create() as second:
                            yield wrap(second)

                    try:
                        await test_fn(wrap(FaultProxy(inner)), reopen)
                        result.tests_passed += 1
                        if on_result:
                            on_result(cap, test_fn.__name__, True, None)
                    except NotApplicable as e:
                        result.tests_skipped += 1
                        report.skipped[cap] = f"{test_fn.__name__}: {e}"
                    except Exception as e:
                        result.tests_failed += 1
                        result.failures.append(f"{test_fn.__name__}: {e}")
                        if on_result:
                            on_result(
                                cap, test_fn.__name__, False, traceback.format_exc()
                            )
            result.passed = result.tests_failed == 0
            if progress and progress.on_capability_end:
                progress.on_capability_end(cap)
    return report
