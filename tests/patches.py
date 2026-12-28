"""Candidate fixes applied to the pinned langgraph 1.3.5, as context managers.

AppendAllFutures: the checkpoint save waits for every put_writes future of
its step, not only the ones that touch a DeltaChannel (_loop.py L573-576 and
L1441, L1810-1811). This is the ordering the spec's Variant = AppendAllFutures
describes and the one PR #8055 proposed on its own base.

Fix9034: on resume, a handler task whose writes are already saved gets them
back, like _reapply_writes_to_succeeded_nodes does for ordinary tasks
(_loop.py L936-955; the one-line change proposed in PR #9034).
"""
import concurrent.futures
import contextlib
import threading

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
    sync, async_ = _loop.SyncPregelLoop, _loop.AsyncPregelLoop
    orig_enter, orig_aenter = sync.__enter__, async_.__aenter__

    def track(loop):
        loop._track_all = _TrackAll(loop, loop.submit)
        loop.submit = loop._track_all.submit

    def __enter__(self):
        out = orig_enter(self)
        track(self)
        return out

    async def __aenter__(self):
        out = await orig_aenter(self)
        track(self)
        return out

    sync.__enter__, async_.__aenter__ = __enter__, __aenter__
    try:
        yield
    finally:
        sync.__enter__, async_.__aenter__ = orig_enter, orig_aenter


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
def lock_put_writes():
    """PregelLoop.put_writes under a lock the loop owns (the #8115 fix idea).

    The unlocked region is the rebuild and extend of checkpoint_pending_writes
    (_loop.py L522-524, L543). It sits in the middle of put_writes and cannot be
    wrapped from outside, so the lock is held for the whole call; a fix in
    place would hold it for those lines only.
    """
    cls = _loop.PregelLoop
    orig_init, orig = cls.__init__, cls.put_writes

    def __init__(self, *args, **kwargs):
        self._pending_writes_lock = threading.Lock()
        orig_init(self, *args, **kwargs)

    def put_writes(self, task_id, writes, *, cached=False):
        with self._pending_writes_lock:
            return orig(self, task_id, writes, cached=cached)

    cls.__init__, cls.put_writes = __init__, put_writes
    try:
        yield
    finally:
        cls.__init__, cls.put_writes = orig_init, orig


@contextlib.contextmanager
def raise_handler_write_failures():
    """schedule_error_handler raises a failed marker write, as the async loop's
    gather does (_loop.py L2114-2116), where the sync loop only waits (L1852-1854)."""
    cls = _loop.SyncPregelLoop
    orig = cls.schedule_error_handler

    def schedule_error_handler(self, failed_task, error):
        if self._error_handler_write_futs:
            futs, self._error_handler_write_futs = self._error_handler_write_futs, []
            concurrent.futures.wait(futs)
            for fut in futs:
                fut.result()
        return orig(self, failed_task, error)

    cls.schedule_error_handler = schedule_error_handler
    try:
        yield
    finally:
        cls.schedule_error_handler = orig
