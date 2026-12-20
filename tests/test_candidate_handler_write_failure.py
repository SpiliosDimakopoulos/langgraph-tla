"""Candidate: the error handler runs although the marker write it waits for failed.

TLC trace (results/tlc_handler_write.out), HandlerWaitsForMarker violated:
NodeFails(a) -> WriteFails(a, task) -> HandlerRuns(a). schedule_error_handler says "ensure error + ERROR_SOURCE_NODE
writes are durable before handler runs" but drains them with
concurrent.futures.wait (_loop.py L1852-1854), which does not raise. The
handler's side effect runs and its checkpoint is saved; the failure shows up
only when the run ends. The async loop gathers the same futures and raises
before the handler (the control below).
"""
import asyncio

import pytest

from faults import FaultId, MemoryFaultSaver, WriteFailed
from graphs import failing_with_handler

MARKER = FaultId("put_writes", 0, "a", "__error__,__error_source_node__")


def test_candidate_handler_runs_after_failed_marker_write_sync():
    calls = {"a": 0, "h": 0}
    saver = MemoryFaultSaver("fail", MARKER)
    graph = failing_with_handler(calls, saver)
    cfg = {"configurable": {"thread_id": "t"}}
    with pytest.raises(WriteFailed):
        graph.invoke({"log": []}, cfg, durability="sync")
    assert calls["h"] == 1
    assert graph.get_state(cfg).values["log"] == ["h#1"]


def test_candidate_async_control_raises():
    calls = {"a": 0, "h": 0}
    saver = MemoryFaultSaver("fail", MARKER)
    graph = failing_with_handler(calls, saver)
    cfg = {"configurable": {"thread_id": "t"}}
    with pytest.raises(WriteFailed):
        asyncio.run(graph.ainvoke({"log": []}, cfg, durability="sync"))
    assert calls["h"] == 0
