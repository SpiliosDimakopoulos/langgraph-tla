"""Name every saver call of a run by what it saves, and crash or fail one of them.

The n-th call of a run is not a stable address: saver calls run on background
threads and start in an order the scheduler picks. A FaultId says what the
call saves instead:

- method: put or put_writes;
- step: of the checkpoint a put saves, or of the checkpoint the writes of a
  put_writes attach to (the task ran in the step after it);
- task: the task path put_writes is given (_loop.py L554-565) without the pull
  prefix, so a node's name, or "a, node_error_handler, 0000000000" for the
  handler of a; empty for a put;
- channels: the sorted channel names of the writes; empty for a put;
- occurrence: how many earlier calls of this saver had the same four fields
  (a task that runs again on resume writes the same channels again).

FaultSaver is a mixin over a saver class. Armed with a fault and an id it

- crash: copies what is durable when that call starts, and from then on every
  call raises SimulatedCrash (the process is dead). restarted() is a fresh
  saver that holds only the copy;
- fail: makes that one call raise WriteFailed; the saver stays in use.
"""
import contextlib
import copy
import threading
from typing import NamedTuple

from langgraph.checkpoint.memory import InMemorySaver

from graphs import WAIT

PULL = "~__pregel_pull, "


class SimulatedCrash(Exception):
    pass


class WriteFailed(OSError):
    pass


class FaultId(NamedTuple):
    method: str
    step: int
    task: str = ""
    channels: str = ""
    occurrence: int = 0

    def __str__(self):
        return "/".join(str(field) for field in self if field != "")


class FaultSaver:
    def arm(self, fault, at, counter):
        self.fault = fault
        self.at = at
        self.counter = counter
        self.seen = []
        self.steps = {}
        self.task_names = {}
        self.snapshot = None
        self.counter_at_crash = None
        self.dead = False
        # SqliteSaver and PostgresSaver keep a lock of their own in self.lock
        self.entry = threading.Condition()
        self.opened = contextlib.ExitStack()

    def _enter(self, method, step, task="", channels=""):
        """Name the call that starts now and apply the fault if it is the armed one.

        The caller holds self.entry until the call has taken effect, so a
        crash copies a store that no other call is halfway through changing.
        """
        if self.dead:
            raise SimulatedCrash("the process is dead")
        key = (method, step, task, channels)
        call = FaultId(*key, sum(c[:4] == key for c in self.seen))
        self.seen.append(call)
        if call != self.at:
            return
        if self.fault == "fail":
            raise WriteFailed(f"{call} failed")
        self.counter_at_crash = dict(self.counter)
        self.snapshot = self.freeze()
        self.dead = True
        self.entry.notify_all()
        raise SimulatedCrash(f"crash at {call}")

    def put(self, config, checkpoint, metadata, new_versions):
        with self.entry:
            self.steps[checkpoint["id"]] = metadata["step"]
            self.entry.notify_all()
            self._enter("put", metadata["step"])
            return super().put(config, checkpoint, metadata, new_versions)

    def put_writes(self, config, writes, task_id, task_path=""):
        parent = config["configurable"]["checkpoint_id"]
        task = task_path.removeprefix(PULL)
        channels = ",".join(sorted({c for c, _ in writes}))
        with self.entry:
            # The save of the parent checkpoint was submitted first (_loop.py
            # L1445) but may start later; its step is known once it has. A
            # write that reaches the store ahead of its checkpoint is therefore
            # an order this saver never produces.
            assert self.entry.wait_for(lambda: self.dead or parent in self.steps, WAIT), \
                f"writes of {task} attach to a checkpoint that was never saved"
            self.task_names[task_id] = task
            self._enter("put_writes", self.steps.get(parent), task, channels)
            return super().put_writes(config, writes, task_id, task_path)

    def hit(self):
        """Whether the armed call was reached, exactly once."""
        return self.seen.count(self.at) == 1


class MemoryFaultSaver(FaultSaver, InMemorySaver):
    def __init__(self, fault=None, at=None, counter=()):
        super().__init__()
        self.arm(fault, at, counter)

    def freeze(self):
        return copy.deepcopy((self.storage, self.writes, self.blobs))

    def restarted(self):
        s = InMemorySaver()
        storage, writes, blobs = copy.deepcopy(self.snapshot)
        s.storage.update(storage)
        s.writes.update(writes)
        s.blobs.update(blobs)
        return s
