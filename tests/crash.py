"""A saver that crashes at a chosen point and keeps what was durable then.

The process "dies" when the next checkpoint save begins (put entry). At that
instant a deep copy of the saver's storage is frozen; that copy is all a
restarted process would see. The node's put_writes runs on a background
thread and is held until the save begins, or until the loop itself waits on
it, which is the adversarial but legal schedule for a slow write.
"""
import copy
import threading

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.pregel import _loop


class SimulatedCrash(Exception):
    pass


class CrashAtPutSaver(InMemorySaver):
    def __init__(self, hold_channel, crash_step):
        super().__init__()
        self.hold_channel = hold_channel
        self.crash_step = crash_step
        self.release = threading.Event()
        self.snapshot = None

    def put_writes(self, config, writes, task_id, task_path=""):
        if any(c == self.hold_channel for c, _ in writes):
            assert self.release.wait(5), "held write was never released"
        return super().put_writes(config, writes, task_id, task_path)

    def put(self, config, checkpoint, metadata, new_versions):
        if metadata.get("step") == self.crash_step and self.snapshot is None:
            self.snapshot = copy.deepcopy((self.storage, self.writes, self.blobs))
            self.release.set()
            raise SimulatedCrash(f"crash at put of step {self.crash_step}")
        return super().put(config, checkpoint, metadata, new_versions)

    def restarted(self):
        """A fresh saver holding only what was durable at the crash."""
        s = InMemorySaver()
        storage, writes, blobs = copy.deepcopy(self.snapshot)
        s.storage.update(storage)
        s.writes.update(writes)
        s.blobs.update(blobs)
        return s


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
        assert saver.snapshot is not None, "the crash point was never reached"
        resumed = graph_factory(counter, saver.restarted())
        out = resumed.invoke(None, cfg, durability="sync")
    finally:
        undo()
    return counter["charge"], out
