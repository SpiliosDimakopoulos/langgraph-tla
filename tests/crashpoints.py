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

The enumeration is one mixin, EnumSaver, over the saver class of a backend.
A backend says how to copy what is durable (freeze), how a fresh saver opens
that copy (restarted) and what the copy holds (durable_summary):

- memory: InMemorySaver, a deep copy of its dicts;
- sqlite: SqliteSaver on a file per run. It commits inside every put and
  put_writes (checkpoint/sqlite/__init__.py L200-207), so the copy is taken
  through a second connection, which sees committed rows only, with the
  backup API;
- postgres: PostgresSaver in a schema per run, needs POSTGRES_URL. The copy is
  a second schema filled through a second connection.

In async mode the saver calls run in the background while the nodes run, so
which comes first is a race that a slower store settles differently. Saver
calls and node runs are therefore events that take turns in a given order
(take_turn); tests/test_crashpoints.py gives every saver the order the
memory saver took.

Nothing here judges the outcome. It records side-effect counts, which calls
ran, what the frozen store held and what the caller saw.
"""
import contextlib
import copy
import json
import os
import sqlite3
import tempfile
import threading
import uuid

import psycopg
from psycopg.rows import dict_row

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.checkpoint.postgres import PostgresSaver
from langgraph.checkpoint.sqlite import SqliteSaver


class SimulatedCrash(Exception):
    pass


class WriteFailed(OSError):
    pass


WAIT = 5


class EnumSaver:
    def arm(self, fault, k, order):
        self.fault = fault
        self.k = k
        self.order = order
        self.calls = []
        self.events = []
        self.snapshot = None
        self.dead = False
        self.failed_call = None
        # SqliteSaver and PostgresSaver keep a lock of their own in self.lock
        self.turn = threading.Condition()
        self.opened = contextlib.ExitStack()
        self.counter = None
        self.counter_at_crash = None

    def take_turn(self, event):
        """Wait until event is next in self.order; past its end events come as they do.

        The caller holds self.turn until the event has taken effect.
        """
        assert self.turn.wait_for(lambda: self.dead or len(self.events) >= len(self.order)
                                  or self.order[len(self.events)] == event, WAIT), \
            f"{event} never got its turn after {self.events}"
        if not self.dead:
            self.events.append(event)
            self.turn.notify_all()

    def _enter(self, call):
        self.take_turn(call)
        if self.dead:
            raise SimulatedCrash("process already dead")
        i = len(self.calls)
        self.calls.append(call)
        if i == self.k and self.fault == "crash":
            self.counter_at_crash = dict(self.counter)
            self.snapshot = self.freeze()
            self.dead = True
            raise SimulatedCrash(f"crash at {call}, call {i}")
        if i == self.k and self.fault == "fail" and call.startswith("put_writes"):
            self.failed_call = call
            raise WriteFailed(f"put_writes failed at call {i}")

    def put_writes(self, config, writes, task_id, task_path=""):
        chans = ",".join(sorted({c for c, _ in writes}))
        with self.turn:
            self._enter(f"put_writes:{chans}")
            return super().put_writes(config, writes, task_id, task_path)

    def put(self, config, checkpoint, metadata, new_versions):
        with self.turn:
            self._enter(f"put:step{metadata.get('step')}")
            return super().put(config, checkpoint, metadata, new_versions)


class Effects(dict):
    """Runs per node. A run takes its turn among the saver calls of its process."""

    def __init__(self, saver):
        super().__init__(charge=0, a=0, b=0, h=0)
        self.saver = saver

    def __setitem__(self, node, runs):
        with self.saver.turn:
            self.saver.take_turn(f"node:{node}")
            super().__setitem__(node, runs)


class MemoryEnum(EnumSaver, InMemorySaver):
    def __init__(self, fault, k, order):
        super().__init__()
        self.arm(fault, k, order)

    def freeze(self):
        return copy.deepcopy((self.storage, self.writes, self.blobs))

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


class SqliteEnum(EnumSaver, SqliteSaver):
    def __init__(self, fault, k, order):
        self.arm(fault, k, order)
        self.folder = self.opened.enter_context(tempfile.TemporaryDirectory())
        self.path = os.path.join(self.folder, "live.sqlite")
        super().__init__(self.connect(self.path))

    def connect(self, path):
        conn = sqlite3.connect(path, check_same_thread=False)
        self.opened.callback(conn.close)
        return conn

    def freeze(self):
        frozen = os.path.join(self.folder, "frozen.sqlite")
        with contextlib.closing(sqlite3.connect(self.path)) as src, \
                contextlib.closing(sqlite3.connect(frozen)) as dst:
            src.backup(dst)
        return frozen

    def restarted(self):
        return SqliteSaver(self.connect(self.snapshot))

    def durable_summary(self):
        with contextlib.closing(sqlite3.connect(self.snapshot)) as conn:
            steps = [json.loads(m)["step"] for (m,) in
                     conn.execute("SELECT metadata FROM checkpoints")]
            chans = [c for (c,) in conn.execute("SELECT DISTINCT channel FROM writes")]
        return sorted(steps), sorted(chans)


class PostgresEnum(EnumSaver, PostgresSaver):
    TABLES = ("checkpoints", "checkpoint_blobs", "checkpoint_writes")

    def __init__(self, fault, k, order):
        self.arm(fault, k, order)
        self.schema = f"run_{uuid.uuid4().hex}"
        super().__init__(self.connect(self.schema))
        self.setup()

    def connect(self, schema):
        conn = psycopg.connect(os.environ["POSTGRES_URL"], autocommit=True,
                               prepare_threshold=0, row_factory=dict_row)
        conn.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        conn.execute(f"SET search_path TO {schema}")
        self.opened.callback(conn.close)
        self.opened.callback(conn.execute, f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        return conn

    def freeze(self):
        """A schema with the saver's own tables, filled with the rows committed so far."""
        frozen = self.connect(f"{self.schema}_frozen")
        PostgresSaver(frozen).setup()
        for table in self.TABLES:
            frozen.execute(f"INSERT INTO {table} SELECT * FROM {self.schema}.{table}")
        return frozen

    def restarted(self):
        return PostgresSaver(self.snapshot)

    def durable_summary(self):
        steps = [r["metadata"]["step"] for r in
                 self.snapshot.execute("SELECT metadata FROM checkpoints")]
        chans = [r["channel"] for r in
                 self.snapshot.execute("SELECT DISTINCT channel FROM checkpoint_writes")]
        return sorted(steps), sorted(chans)


SAVERS = {"memory": MemoryEnum, "sqlite": SqliteEnum, "postgres": PostgresEnum}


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


def run_cell(backend, factory, first_input, counter_key, mode, fault=None, k=None, order=()):
    """One run with an optional fault at call k; returns an observation dict and its events.

    Events are the saver calls and node runs of the first process, in the order
    they took effect. They follow the given order for as long as it lasts.
    """
    cfg = {"configurable": {"thread_id": "t"}}
    saver = SAVERS[backend](fault, k, order)
    with saver.opened:
        counter = saver.counter = Effects(saver)
        graph = factory(counter, saver)
        obs = {"mode": mode, "fault": fault or "none", "k": k}
        if fault == "crash":
            first_errs, _ = _invoke_all(graph, first_input, cfg, mode, saver)
            if saver.snapshot is None:
                obs.update(reached=False, calls=saver.calls)
                return obs, saver.events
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
            return obs, saver.events
        if fault == "fail":
            errs, out = _invoke_all(graph, first_input, cfg, mode)
            obs.update(reached=saver.failed_call is not None, call=saver.failed_call,
                       effects=counter[counter_key], errors=errs, completed=out is not None,
                       final=out, calls=saver.calls)
            return obs, saver.events
        errs, out = _invoke_all(graph, first_input, cfg, mode)
        obs.update(effects=counter[counter_key], errors=errs, completed=out is not None,
                   final=out, calls=saver.calls)
        return obs, saver.events
