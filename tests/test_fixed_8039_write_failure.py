"""Mirror: with every put_writes future awaited (AppendAllFutures), the
failed write is raised by the save itself (_loop.py L1811 calls
fut.result()), so the checkpoint after the node is never saved."""
import asyncio

import pytest

from faults import FaultId, MemoryFaultSaver, WriteFailed
from graphs import charge_graph
from patches import append_all_futures


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("entry", ["invoke", "ainvoke"])
def test_fixed_8039_write_failure(entry, mode):
    saver = MemoryFaultSaver("fail", FaultId("put_writes", 0, "charge", "charges"))
    graph = charge_graph({"charge": 0}, saver)
    cfg = {"configurable": {"thread_id": "t"}}
    with append_all_futures(), pytest.raises(WriteFailed):
        if entry == "invoke":
            graph.invoke({"n": 1}, cfg, durability=mode)
        else:
            asyncio.run(graph.ainvoke({"n": 1}, cfg, durability=mode))
    assert saver.hit()
    assert graph.get_state(cfg).metadata["step"] == 0
