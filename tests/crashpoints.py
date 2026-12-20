"""Crash or fail every persistence call of one run, then resume.

A run of a small graph makes a fixed sequence of saver calls (put and
put_writes). EnumSaver numbers them in the order they start. For a chosen
index k it either

- crash: freezes a copy of what is durable when call k starts, and from then
  on every call raises (the process is dead). A fresh saver holding only the
  frozen copy resumes the thread; or
- fail: call k raises WriteFailed once (only put_writes calls are failed;
  a put at k is left alone), the run goes on as the library decides, and the
  same saver resumes the thread.

Nothing here judges the outcome. It records side-effect counts, which calls
ran, what the frozen store held and what the caller saw.
"""
import copy
import threading

from langgraph.checkpoint.memory import InMemorySaver


class SimulatedCrash(Exception):
    pass


class WriteFailed(OSError):
    pass


class EnumSaver(InMemorySaver):
    def __init__(self, fault=None, k=None):
        super().__init__()
        self.fault = fault
        self.k = k
        self.calls = []
        self.snapshot = None
        self.dead = False
        self.failed_call = None
        self.lock = threading.RLock()
        self.counter = None
        self.counter_at_crash = None

    def _enter(self, kind, detail):
        with self.lock:
            if self.dead:
                raise SimulatedCrash("process already dead")
            i = len(self.calls)
            self.calls.append(f"{kind}:{detail}")
            if i == self.k and self.fault == "crash":
                self.snapshot = copy.deepcopy((self.storage, self.writes, self.blobs))
                self.counter_at_crash = dict(self.counter or {})
                self.dead = True
                raise SimulatedCrash(f"crash at call {i} ({kind})")
            if i == self.k and self.fault == "fail" and kind == "put_writes":
                self.failed_call = self.calls[-1]
                raise WriteFailed(f"put_writes failed at call {i}")

    def put_writes(self, config, writes, task_id, task_path=""):
        chans = ",".join(sorted({c for c, _ in writes}))
        self._enter("put_writes", chans)
        with self.lock:
            return super().put_writes(config, writes, task_id, task_path)

    def put(self, config, checkpoint, metadata, new_versions):
        self._enter("put", f"step{metadata.get('step')}")
        with self.lock:
            return super().put(config, checkpoint, metadata, new_versions)

    def restarted(self):
        s = InMemorySaver()
        storage, writes, blobs = copy.deepcopy(self.snapshot)
        s.storage.update(storage)
        s.writes.update(writes)
        s.blobs.update(blobs)
        return s

    def durable_summary(self):
        """Steps of saved checkpoints and channels of saved writes in the frozen copy."""
        storage, writes, _ = self.snapshot
        steps, chans = [], []
        for ns in storage.values():
            for by_ns in ns.values():
                for _cid, (_ckpt, meta, _parent) in by_ns.items():
                    meta = self.serde.loads_typed(meta) if isinstance(meta, tuple) else meta
                    steps.append(meta.get("step") if isinstance(meta, dict) else None)
        for w in writes.values():
            for (_tid, chan, _val, _path) in w.values():
                chans.append(chan)
        return sorted(s for s in steps if s is not None), sorted(set(chans))


def _invoke_all(graph, first_input, cfg, mode, saver=None, attempts=3):
    """Invoke, then resume with None until a run returns or attempts run out.

    A dead process (saver.dead) is never invoked again.
    """
    errors = []
    inp = first_input
    for _ in range(attempts):
        try:
            return errors, graph.invoke(inp, cfg, durability=mode)
        except Exception as e:  # observation: record every error type
            errors.append(type(e).__name__)
        if saver is not None and saver.dead:
            return errors, None
        inp = None
    return errors, None


def run_cell(factory, first_input, counter_key, mode, fault=None, k=None):
    """One run with an optional fault at call k; returns an observation dict."""
    counter = {"charge": 0, "a": 0, "b": 0, "h": 0}
    cfg = {"configurable": {"thread_id": "t"}}
    saver = EnumSaver(fault, k)
    saver.counter = counter
    graph = factory(counter, saver)
    obs = {"mode": mode, "fault": fault or "none", "k": k}
    if fault == "crash":
        first_errs, _ = _invoke_all(graph, first_input, cfg, mode, saver)
        if saver.snapshot is None:
            obs.update(reached=False, calls=saver.calls)
            return obs
        # effects of the dead process after the crash instant never happened
        before = saver.counter_at_crash[counter_key]
        after = dict(saver.counter_at_crash)
        steps, chans = saver.durable_summary()
        errs, out = _invoke_all(factory(after, saver.restarted()), first_input
                                if not steps else None, cfg, mode)
        obs.update(reached=True, call=saver.calls[k], first_errors=first_errs,
                   effects_before_crash=before, effects=after[counter_key],
                   durable_steps=steps, durable_write_channels=chans,
                   resume_errors=errs, completed=out is not None, final=out)
        return obs
    if fault == "fail":
        errs, out = _invoke_all(graph, first_input, cfg, mode)
        obs.update(reached=saver.failed_call is not None, call=saver.failed_call,
                   effects=counter[counter_key], errors=errs, completed=out is not None,
                   final=out, calls=saver.calls)
        return obs
    errs, out = _invoke_all(graph, first_input, cfg, mode)
    obs.update(effects=counter[counter_key], errors=errs, completed=out is not None,
               final=out, calls=saver.calls)
    return obs
