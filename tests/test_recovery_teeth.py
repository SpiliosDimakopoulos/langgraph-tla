"""Each family fails on a saver built to break it, and the sqlite file saver passes."""

from __future__ import annotations

import copy
import time

import pytest
from langgraph.checkpoint.conformance import checkpointer_test
from langgraph.checkpoint.memory import InMemorySaver

from recovery import validate_recovery
from recovery.savers import memory_checkpointer, sqlite_file_checkpointer

_DISK: dict = {}


class FlushOnCloseSaver(InMemorySaver):
    """Durable only when closed in good order: a crash loses everything since open."""

    def __init__(self) -> None:
        super().__init__()
        for name, value in copy.deepcopy(_DISK).items():
            getattr(self, name).update(value)

    def close(self) -> None:
        _DISK.update(
            copy.deepcopy({n: getattr(self, n) for n in ("storage", "writes", "blobs")})
        )


class AppendingSaver(InMemorySaver):
    """put_writes keyed by call, not by (task_id, idx): a retry duplicates."""

    calls = 0

    def put_writes(self, config, writes, task_id, task_path=""):
        AppendingSaver.calls += 1
        key = (
            config["configurable"]["thread_id"],
            "",
            config["configurable"]["checkpoint_id"],
        )
        for idx, (c, v) in enumerate(writes):
            self.writes[key][(task_id, AppendingSaver.calls * 100 + idx)] = (
                task_id,
                c,
                self.serde.dumps_typed(v),
                task_path,
            )


class RestampingSaver(InMemorySaver):
    """A put of a stored id is kept under a new, older id: a resend leaves two copies."""

    def put(self, config, checkpoint, metadata, new_versions):
        same = {**config["configurable"], "checkpoint_id": checkpoint["id"]}
        if self.get_tuple({"configurable": same}):
            checkpoint = {**checkpoint, "id": "0" + checkpoint["id"][1:]}
        return super().put(config, checkpoint, metadata, new_versions)


class LossySaver(InMemorySaver):
    """put_writes reads the pending writes, waits, writes back: threads overwrite."""

    def put_writes(self, config, writes, task_id, task_path=""):
        key = (
            config["configurable"]["thread_id"],
            "",
            config["configurable"]["checkpoint_id"],
        )
        pending = dict(self.writes[key])
        time.sleep(0.01)
        for idx, (c, v) in enumerate(writes):
            pending[(task_id, idx)] = (task_id, c, self.serde.dumps_typed(v), task_path)
        self.writes[key] = pending


@checkpointer_test(name="LossySaver")
async def lossy():
    yield LossySaver()


@checkpointer_test(name="FlushOnCloseSaver")
async def flush_on_close():
    saver = FlushOnCloseSaver()
    yield saver
    saver.close()


@checkpointer_test(name="RestampingSaver")
async def restamping():
    yield RestampingSaver()


@checkpointer_test(name="AppendingSaver")
async def appending():
    yield AppendingSaver()


@pytest.mark.asyncio
async def test_buffering_saver_is_skipped_by_probe_and_fails_when_declared():
    probed = await validate_recovery(
        flush_on_close, capabilities={"durable_after_crash"}
    )
    assert probed.results["durable_after_crash"].passed is None
    declared = await validate_recovery(
        flush_on_close, capabilities={"durable_after_crash"}, shared_store=True
    )
    assert declared.results["durable_after_crash"].tests_failed == 2


@pytest.mark.asyncio
async def test_non_idempotent_saver_fails_retry():
    report = await validate_recovery(appending, capabilities={"idempotent_retry"})
    (failure,) = report.results["idempotent_retry"].failures
    assert failure.startswith("test_recovery_put_writes_retry_after_lost_ack")


@pytest.mark.asyncio
async def test_restamping_saver_fails_put_retry():
    report = await validate_recovery(restamping, capabilities={"idempotent_retry"})
    (failure,) = report.results["idempotent_retry"].failures
    assert failure.startswith("test_recovery_put_retry_after_lost_ack: checkpoints after resend")


@pytest.mark.asyncio
async def test_lossy_saver_fails_concurrency_in_threads_only():
    threads = await validate_recovery(
        lossy, capabilities={"concurrent_put_writes"}, sync=True
    )
    assert (
        "acknowledged writes missing"
        in threads.results["concurrent_put_writes"].failures[0]
    )
    # InMemorySaver.aput_writes never awaits: on one event loop the calls run in turn.
    one_loop = await validate_recovery(lossy, capabilities={"concurrent_put_writes"})
    assert one_loop.results["concurrent_put_writes"].passed is True


@pytest.mark.asyncio
@pytest.mark.parametrize("sync", [False, True])
async def test_memory_put_writes_is_not_atomic(sync):
    report = await validate_recovery(memory_checkpointer, sync=sync)
    assert (
        report.results["failed_call_atomic"]
        .failures[0]
        .startswith(
            "test_recovery_failed_put_writes_leaves_nothing: partial batch stored"
        )
    )


@pytest.mark.asyncio
async def test_sqlite_file_passes_all():
    report = await validate_recovery(sqlite_file_checkpointer)
    assert report.store == "shared" and report.passed_all(), report.to_dict()
