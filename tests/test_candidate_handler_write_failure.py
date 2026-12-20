"""Candidate: the error handler runs although the marker write it waits for failed.

TLC trace (results/tlc_handler_write.out): NodeFails -> MarkerFail ->
HandlerRuns. schedule_error_handler says "ensure error + ERROR_SOURCE_NODE
writes are durable before handler runs" but drains them with
concurrent.futures.wait (_loop.py L1852-1854), which does not raise. The
handler's side effect runs and its checkpoint is saved; the failure shows up
only when the run ends. The async loop gathers the same futures and raises
before the handler (the control below).
"""
import asyncio

import pytest

from faults import FailWritesSaver, WriteFailed, failing_with_handler
from graphs import assert_pinned

MARKER = "__error_source_node__"


def test_candidate_handler_runs_after_failed_marker_write_sync():
    assert_pinned()
    calls = {"a": 0, "h": 0}
    saver = FailWritesSaver(MARKER)
    graph = failing_with_handler(calls, saver)
    cfg = {"configurable": {"thread_id": "t"}}
    with pytest.raises(WriteFailed):
        graph.invoke({"log": []}, cfg, durability="sync")
    assert calls["h"] == 1
    assert graph.get_state(cfg).values["log"] == ["h#1"]


def test_candidate_async_control_raises():
    assert_pinned()
    calls = {"a": 0, "h": 0}
    saver = FailWritesSaver(MARKER)
    graph = failing_with_handler(calls, saver)
    with pytest.raises(WriteFailed):
        asyncio.run(graph.ainvoke({"log": []}, {"configurable": {"thread_id": "t"}}, durability="sync"))
    assert calls["h"] == 0
