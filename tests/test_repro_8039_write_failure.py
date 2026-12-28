"""#8039, second axis: the checkpoint after the node is saved although its write failed.

TLC trace (results/tlc_8039_write_failure.out), NoCheckpointPastFailedWrite
violated: RunNode(a) -> RunNode(b) -> WriteFails(a, task) -> PutBegin -> PutDone. The save of the next checkpoint does not wait for the
node's ordinary write (only DeltaChannel futures are collected, _loop.py
L573-576), so it goes ahead; the failure surfaces only when the background
executor shuts down at the end of the run, after that save.
"""
import asyncio

import pytest

from faults import FaultId, MemoryFaultSaver, WriteFailed
from graphs import charge_graph


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("entry", ["invoke", "ainvoke"])
def test_repro_8039_write_failure(entry, mode):
    saver = MemoryFaultSaver("fail", FaultId("put_writes", 0, "charge", "charges"))
    graph = charge_graph({"charge": 0}, saver)
    cfg = {"configurable": {"thread_id": "t"}}
    with pytest.raises(WriteFailed):
        if entry == "invoke":
            graph.invoke({"n": 1}, cfg, durability=mode)
        else:
            asyncio.run(graph.ainvoke({"n": 1}, cfg, durability=mode))
    assert saver.hit()
    assert graph.get_state(cfg).metadata["step"] == 1
