"""Crash or fail every saver call of one run, then resume, and record what happened.

points() runs a graph once unfaulted to learn the FaultIds of its saver calls
(faults.py), then once per id with a fault armed at it:

- crash: the process dies when the call starts. A new process, with a saver
  that holds only what was durable then and with the node counters as they
  were then, resumes the thread;
- fail: the call raises WriteFailed once (put_writes ids only) and the same
  process resumes the thread.

Schedule. langgraph hands every put and put_writes to a thread pool and goes
on (_loop.py L559, L1445), so what is durable when a call starts depends on
thread timing: a save can start before a write submitted ahead of it (#8039),
and the next step's node can run while the save is in flight. The table is
recorded on one named schedule, in_submission_order: each saver call finishes
before the thread that submitted it goes on. Other schedules are separate
tests (crash.py, race.py).

Savers. A backend says how to copy what is durable (freeze) and how a fresh
saver opens the copy (restarted); what the copy holds is read back through the
saver's own list():

- memory: InMemorySaver, a deep copy of its dicts (faults.py);
- sqlite: SqliteSaver on a file per run. It commits inside every put and
  put_writes (checkpoint/sqlite/__init__.py L200-207), so the copy is taken
  through a second connection, which sees committed rows only, with the
  backup API;
- postgres: PostgresSaver in a schema per run, needs POSTGRES_URL. The copy is
  a second schema filled through a second connection.

Nothing here judges the outcome; tools/make_table.py does. A run only has to
hit its fault once, raise nothing but the expected errors and end in the state
its node counters imply.
"""
import collections
import concurrent.futures
import contextlib
import os
import sqlite3
import tempfile
import uuid

import psycopg
from psycopg.rows import dict_row

from langgraph.checkpoint.postgres import PostgresSaver
from langgraph.checkpoint.sqlite import SqliteSaver
from langgraph.pregel._executor import BackgroundExecutor

from faults import FaultSaver, MemoryFaultSaver, SimulatedCrash, WriteFailed
from graphs import TransientFailure, charge_graph, handler_graph

CFG = {"configurable": {"thread_id": "t"}}
MODES = ("sync", "async", "exit")
EXPECTED = (SimulatedCrash, WriteFailed, TransientFailure)
# factory, first input, final state given the runs per node
GRAPHS = {
    "charge": (charge_graph, {"n": 1, "charges": []},
               lambda runs: {"n": 1, "charges": [f"c{runs['charge']}"]}),
    "handler": (handler_graph, {"log": []},
                lambda runs: {"log": [f"h#{runs['h']}", "b ok"]}),
}


@contextlib.contextmanager
def in_submission_order():
    orig = BackgroundExecutor.submit

    def submit(self, fn, *args, **kwargs):
        fut = orig(self, fn, *args, **kwargs)
        if fn.__name__ in ("put_writes", "_put_checkpoint_after_previous"):
            concurrent.futures.wait([fut])
        return fut

    BackgroundExecutor.submit = submit
    try:
        yield
    finally:
        BackgroundExecutor.submit = orig


class SqliteFaultSaver(FaultSaver, SqliteSaver):
    def __init__(self, fault, at, counter):
        self.arm(fault, at, counter)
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


class PostgresFaultSaver(FaultSaver, PostgresSaver):
    TABLES = ("checkpoints", "checkpoint_blobs", "checkpoint_writes")

    def __init__(self, fault, at, counter):
        self.arm(fault, at, counter)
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


SAVERS = {"memory": MemoryFaultSaver, "sqlite": SqliteFaultSaver, "postgres": PostgresFaultSaver}


def run_cell(backend, graph, mode, fault=None, at=None):
    """One thread run to its end, with an optional fault at one saver call.

    Returns the record of the run and the ids of the saver calls of the first
    process. The record has what each invocation raised (or "returned"), the
    runs per node, the final state and, after a crash, the runs per node and
    the durable checkpoints (step) and writes (step, task, channel, value) at
    the crash.
    """
    factory, first_input, final = GRAPHS[graph]
    runs = collections.Counter()
    saver = SAVERS[backend](fault, at, runs)
    with saver.opened:
        process = factory(runs, saver)
        record = {"invocations": []}
        given = first_input
        while len(record["invocations"]) < 4:
            try:
                out = process.invoke(given, CFG, durability=mode)
                seen = "returned"
            except EXPECTED as e:
                seen = type(e).__name__
            record["invocations"].append(seen)
            if saver.dead and "durable" not in record:
                # what the dead process did after the crash never happened
                runs = collections.Counter(saver.counter_at_crash)
                survivor = saver.restarted()
                checkpoints, writes = [], []
                for saved in survivor.list(CFG):
                    step = saved.metadata["step"]
                    checkpoints.append(step)
                    writes += [[step, saver.task_names[task_id], channel, repr(value)]
                               for task_id, channel, value in saved.pending_writes]
                record.update(runs_before_crash=dict(runs),
                              durable={"checkpoints": sorted(checkpoints),
                                       "writes": sorted(writes)})
                process = factory(runs, survivor)
                given = first_input if not checkpoints else None
            elif seen == "returned":
                break
            else:
                given = None
        assert fault is None or saver.hit(), f"{at} was hit {saver.seen.count(at)} times"
        assert seen == "returned", record
        assert out == final(runs), (out, record)
        record.update(calls=[str(c) for c in saver.seen], runs=dict(runs), final=out)
        return record, saver.seen


def points(backend, graph, mode):
    """The unfaulted run, a crash at each of its saver calls, a failure at each put_writes."""
    baseline, calls = run_cell(backend, graph, mode)
    out = {"baseline": baseline, "crash": [], "fail": []}
    for fault in ("crash", "fail"):
        for at in calls:
            if fault == "crash" or at.method == "put_writes":
                out[fault].append({"id": str(at), **run_cell(backend, graph, mode, fault, at)[0]})
    return out
