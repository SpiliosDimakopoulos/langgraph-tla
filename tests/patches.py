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
