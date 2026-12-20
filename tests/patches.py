"""Candidate fixes applied to the pinned langgraph 1.3.5, as context managers.

AppendAllFutures: the checkpoint save waits for every put_writes future of
its step, not only the ones that touch a DeltaChannel (_loop.py L573-576 and
L1441, L1810-1811). This is the ordering the spec's Variant = AppendAllFutures
describes and the one PR #8055 proposed on its own base.

Fix9034: on resume, a handler task whose writes are already saved gets them
back, like _reapply_writes_to_succeeded_nodes does for ordinary tasks
(_loop.py L936-955; the one-line change proposed in PR #9034).
"""
import contextlib

from langgraph.pregel import _loop


class _TrackAll:
    """Wraps loop.submit; every put_writes future joins the save's wait list."""

    def __init__(self, loop, submit):
        self.loop = loop
        self.inner = submit

    def submit(self, fn, *args, **kwargs):
        fut = self.inner(fn, *args, **kwargs)
        loop = self.loop
        if fn == loop.checkpointer_put_writes and loop._delta_write_futs is not None:
            loop._delta_write_futs.append(fut)
        return fut


@contextlib.contextmanager
def append_all_futures():
    cls = _loop.SyncPregelLoop
    orig_enter = cls.__enter__

    def __enter__(self):
        out = orig_enter(self)
        self._track_all = _TrackAll(self, self.submit)
        self.submit = self._track_all.submit
        return out

    cls.__enter__ = __enter__
    try:
        yield
    finally:
        cls.__enter__ = orig_enter


@contextlib.contextmanager
def fix_9034():
    orig = _loop.prepare_node_error_handler_task

    def prepare(task, **kwargs):
        handler = orig(task, **kwargs)
        if handler is not None and not handler.writes:
            handler.writes.extend(
                (c, v) for t, c, v in kwargs["pending_writes"] if t == handler.id
            )
        return handler

    _loop.prepare_node_error_handler_task = prepare
    try:
        yield
    finally:
        _loop.prepare_node_error_handler_task = orig


@contextlib.contextmanager
def lock_put_writes(on_contended=None):
    """PregelLoop.put_writes under one lock per loop (the #8115 fix idea).

    on_contended is called when a thread finds the lock taken, before it
    waits; a test scheduler uses it to let the holder go on.
    """
    cls = _loop.PregelLoop
    orig = cls.put_writes
    locks = {}

    def put_writes(self, task_id, writes, *, cached=False):
        lock = locks.setdefault(id(self), __import__("threading").Lock())
        if not lock.acquire(blocking=False):
            if on_contended is not None:
                on_contended()
            lock.acquire()
        try:
            return orig(self, task_id, writes, cached=cached)
        finally:
            lock.release()

    cls.put_writes = put_writes
    try:
        yield
    finally:
        cls.put_writes = orig


@contextlib.contextmanager
def raise_handler_write_failures():
    """schedule_error_handler re-raises a failed marker write (like the
    async loop's gather) instead of concurrent.futures.wait."""
    cls = _loop.SyncPregelLoop
    orig = cls.schedule_error_handler

    def schedule_error_handler(self, failed_task, error):
        futs = self._error_handler_write_futs or []
        for fut in futs:
            fut.result()
        return orig(self, failed_task, error)

    cls.schedule_error_handler = schedule_error_handler
    try:
        yield
    finally:
        cls.schedule_error_handler = orig
