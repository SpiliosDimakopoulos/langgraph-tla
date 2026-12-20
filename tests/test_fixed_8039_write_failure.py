"""Mirror: with every put_writes future awaited (AppendAllFutures), the
failed write is raised by the save itself (_loop.py L1811 calls
fut.result()), so the checkpoint after the node is never saved."""
import pytest

from faults import FaultId, MemoryFaultSaver, WriteFailed
from graphs import charge_graph
from patches import append_all_futures


def test_fixed_8039_write_failure():
    counter = {"charge": 0}
    saver = MemoryFaultSaver("fail", FaultId("put_writes", 0, "charge", "charges"))
    with append_all_futures():
        graph = charge_graph(counter, saver)
        cfg = {"configurable": {"thread_id": "t"}}
        with pytest.raises(WriteFailed):
            graph.invoke({"n": 1}, cfg, durability="sync")
    assert graph.get_state(cfg).metadata["step"] == 0
