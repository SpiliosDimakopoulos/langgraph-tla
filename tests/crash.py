"""Crash at a checkpoint save while the node's write is still in flight.

The node's put_writes runs on a background thread and is held until the save
crashes, or until the loop itself waits on it, which is the adversarial but
legal schedule for a slow write. The crash keeps a copy of what was durable
(faults.py); that copy is all a restarted process sees.
"""
import threading

from langgraph.pregel import _loop

from faults import WAIT, FaultId, MemoryFaultSaver, SimulatedCrash


class CrashAtPutSaver(MemoryFaultSaver):
    def __init__(self, hold_channel, crash_step):
        super().__init__("crash", FaultId("put", crash_step))
        self.hold_channel = hold_channel
        self.release = threading.Event()

    def put_writes(self, config, writes, task_id, task_path=""):
        if any(c == self.hold_channel for c, _ in writes):
            assert self.release.wait(WAIT), "held write was never released"
        return super().put_writes(config, writes, task_id, task_path)

    def put(self, config, checkpoint, metadata, new_versions):
        try:
            return super().put(config, checkpoint, metadata, new_versions)
        except SimulatedCrash:
            self.release.set()
            raise


def release_when_awaited(saver):
    """The loop waiting on the held write counts as releasing it."""
    cls = _loop.SyncPregelLoop
    orig = cls._put_checkpoint_after_previous

    def wrapped(self, prev, delta_write_futs, *args):
        if delta_write_futs:
            saver.release.set()
        return orig(self, prev, delta_write_futs, *args)

    cls._put_checkpoint_after_previous = wrapped
    return lambda: setattr(cls, "_put_checkpoint_after_previous", orig)


def run_crash_then_resume(graph_factory, saver):
    counter = {"charge": 0}
    cfg = {"configurable": {"thread_id": "t"}}
    undo = release_when_awaited(saver)
    try:
        graph = graph_factory(counter, saver)
        try:
            graph.invoke({"n": 1}, cfg, durability="sync")
        except SimulatedCrash:
            pass
        assert saver.hit(), "the crash point was never reached"
        resumed = graph_factory(counter, saver.restarted())
        out = resumed.invoke(None, cfg, durability="sync")
    finally:
        undo()
    return counter["charge"], out
