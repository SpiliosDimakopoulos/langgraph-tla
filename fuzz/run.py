"""Run one case on one (saver, sync|async) variant until the thread completes,
and compare observations: fault run vs baseline, sync vs async, saver vs saver."""
from __future__ import annotations

import asyncio
import os
import sqlite3
import sys
import tempfile
from collections import Counter

import aiosqlite

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.checkpoint.sqlite import SqliteSaver
from langgraph.checkpoint.sqlite.aio import AsyncSqliteSaver
from langgraph.types import Command

from .gen import Case, Ctx, build
from .proxy import FaultProxy, FaultState, Injected

MAX_ATTEMPTS = 8
DB_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "out", "db")
CFG = {"configurable": {"thread_id": "t"}}
VARIANTS = ("mem/sync", "mem/async", "sqlite/sync", "sqlite/async")
_loop = asyncio.new_event_loop()


class MemStore:
    def __init__(self):
        self.saver = InMemorySaver()

    def open(self):
        return self.saver

    async def aopen(self):
        return self.saver

    def close(self):
        pass

    async def aclose(self):
        pass


class SqliteStore:
    def __init__(self):
        os.makedirs(DB_DIR, exist_ok=True)
        fd, self.path = tempfile.mkstemp(suffix=".db", prefix="lgfuzz", dir=DB_DIR)
        os.close(fd)
        self.conn = None

    def open(self):
        self.close()
        self.conn = sqlite3.connect(self.path, check_same_thread=False)
        self.conn.execute("PRAGMA synchronous=OFF")  # speed only; same SQL path
        return SqliteSaver(self.conn)

    async def aopen(self):
        await self.aclose()
        self.conn = await aiosqlite.connect(self.path)
        await self.conn.execute("PRAGMA synchronous=OFF")
        return AsyncSqliteSaver(self.conn)

    def close(self):
        if self.conn is not None:
            self.conn.close()
            self.conn = None

    async def aclose(self):
        if self.conn is not None:
            await self.conn.close()
            self.conn = None

    def remove(self):
        for ext in ("", "-wal", "-shm"):
            try:
                os.remove(self.path + ext)
            except OSError:
                pass


def _has_injected(e: BaseException, seen=None) -> bool:
    seen = seen or set()
    if e is None or id(e) in seen:
        return False
    seen.add(id(e))
    if isinstance(e, Injected):
        return True
    subs = getattr(e, "exceptions", ())
    return (
        any(_has_injected(s, seen) for s in subs)
        or _has_injected(e.__cause__, seen)
        or _has_injected(e.__context__, seen)
    )


def _next_input(snap, first_input):
    """None when the thread is complete, else (input,)."""
    if snap.created_at is None:
        return (first_input,)
    if not snap.tasks:
        return None
    if snap.interrupts:
        return (Command(resume={i.id: "r" for i in snap.interrupts}),)
    return (None,)


def _observe(ctx: Ctx, errors, surfaced, fired, complete, values, raised_n):
    starts = Counter(e[1] for e in ctx.events if e[0] == "start")
    # a write is durable once both it and the checkpoint it hangs off are stored
    saved, rerun, puts, waiting = set(), set(), set(), {}
    for e in ctx.events:
        if e[0] == "put":
            puts.add((e[1], e[2]))
            saved.update(waiting.pop((e[1], e[2]), ()))
        elif e[0] == "writes":
            key = (e[1], e[4])
            if key in puts:
                saved.update(e[3])
            else:
                waiting.setdefault(key, set()).update(e[3])
        elif e[0] == "start" and e[1] in saved:
            rerun.add(e[1])
    return {
        "complete": complete,
        "errors": errors,
        "final": values,
        "starts": dict(sorted(starts.items())),
        "fired": fired,
        "surfaced": surfaced,
        "raised_n": raised_n,
        "rerun_saved": sorted(rerun),
        "next_empty": sorted({e[1] for e in ctx.events if e[0] == "next_empty_but_tasks"}),
        "events": list(ctx.events),
    }


def run_sync(case: Case, store, fault=True) -> dict:
    ctx = Ctx()
    inner = store.open()
    st = FaultState(case.fault if fault else None, ctx.saved)
    graph = build(case.spec, FaultProxy(inner, st), ctx)
    insp = build(case.spec, inner, Ctx())
    first = {"log": []}
    inp, errors, surfaced, fired, raised_n, complete, values = (first,), [], False, False, 0, False, None
    for _ in range(MAX_ATTEMPTS):
        try:
            graph.invoke(inp[0], CFG, durability=case.durability)
            errors.append(None)
        except Exception as e:  # noqa: BLE001
            errors.append(type(e).__name__)
            surfaced = surfaced or _has_injected(e)
        fired = fired or st.fired
        raised_n += len(st.raised)
        st.raised.clear()
        if st.crashed:
            inner = store.open()
            st = FaultState(None, ctx.saved)
            graph = build(case.spec, FaultProxy(inner, st), ctx)
            insp = build(case.spec, inner, Ctx())
        snap = insp.get_state(CFG)
        inp = _next_input(snap, first)
        if snap.tasks and not snap.next and not snap.interrupts:
            ctx.ev("next_empty_but_tasks", tuple(t.name for t in snap.tasks))
        if inp is None:
            complete, values = True, dict(snap.values)
            break
    store.close()
    return _observe(ctx, errors, surfaced, fired, complete, values, raised_n)


async def _run_async(case: Case, store, fault=True) -> dict:
    ctx = Ctx()
    inner = await store.aopen()
    st = FaultState(case.fault if fault else None, ctx.saved)
    graph = build(case.spec, FaultProxy(inner, st), ctx)
    insp = build(case.spec, inner, Ctx())
    first = {"log": []}
    inp, errors, surfaced, fired, raised_n, complete, values = (first,), [], False, False, 0, False, None
    for _ in range(MAX_ATTEMPTS):
        try:
            await graph.ainvoke(inp[0], CFG, durability=case.durability)
            errors.append(None)
        except Exception as e:  # noqa: BLE001
            errors.append(type(e).__name__)
            surfaced = surfaced or _has_injected(e)
        fired = fired or st.fired
        raised_n += len(st.raised)
        st.raised.clear()
        if st.crashed:
            inner = await store.aopen()
            st = FaultState(None, ctx.saved)
            graph = build(case.spec, FaultProxy(inner, st), ctx)
            insp = build(case.spec, inner, Ctx())
        snap = await insp.aget_state(CFG)
        inp = _next_input(snap, first)
        if snap.tasks and not snap.next and not snap.interrupts:
            ctx.ev("next_empty_but_tasks", tuple(t.name for t in snap.tasks))
        if inp is None:
            complete, values = True, dict(snap.values)
            break
    await store.aclose()
    return _observe(ctx, errors, surfaced, fired, complete, values, raised_n)


def run_variant(case: Case, variant: str, fault=True) -> dict:
    saver, mode = variant.split("/")
    store = MemStore() if saver == "mem" else SqliteStore()
    try:
        if mode == "sync":
            return run_sync(case, store, fault)
        return _loop.run_until_complete(_run_async(case, store, fault))
    finally:
        if saver == "sqlite":
            store.remove()


CROSS_FIELDS = ("complete", "errors", "final", "starts", "surfaced", "rerun_saved")


def _vs_baseline(base: dict, obs: dict) -> list:
    out = []
    if not obs["fired"]:
        return out
    if not obs["complete"]:
        out.append(("never_completes", obs["errors"]))
        return out
    if obs["final"] != base["final"]:
        same = {k: sorted(map(str, v)) if isinstance(v, list) else v for k, v in obs["final"].items()} == {
            k: sorted(map(str, v)) if isinstance(v, list) else v for k, v in base["final"].items()
        }
        out.append(("final_order" if same else "final_differs", (base["final"], obs["final"])))
    if obs["rerun_saved"]:
        out.append(("rerun_after_saved", obs["rerun_saved"]))
    multi = [t for t, n in obs["starts"].items() if t.startswith("h:") and n > base["starts"].get(t, 0)]
    if multi:
        out.append(("handler_multi", multi))
    if not obs["surfaced"]:
        out.append(("write_error_swallowed", obs["errors"]))
    if obs["next_empty"]:
        out.append(("next_empty_but_pending", obs["next_empty"]))
    return out


def check(case: Case, variants=VARIANTS) -> dict:
    """signature -> detail, for every divergence this case shows."""
    f, divs = case.fault, {}

    def add(oracle, where, detail):
        sig = f"{oracle}|{f.kind}|{f.method}|{case.durability}"
        divs.setdefault(sig, []).append((where, detail))

    base = {}
    for mode in ("sync", "async"):
        base[mode] = run_variant(case, f"mem/{mode}", fault=False)
        if not base[mode]["complete"]:
            return {"baseline_incomplete|-|-|" + case.durability: [(mode, base[mode]["errors"])]}
    for k in ("final", "starts", "errors"):
        if base["sync"][k] != base["async"][k]:
            divs.setdefault(f"baseline_sync_async:{k}|-|-|{case.durability}", []).append(
                ("mem", (base["sync"][k], base["async"][k]))
            )
    obs = {v: run_variant(case, v) for v in variants}
    for v, o in obs.items():
        for oracle, detail in _vs_baseline(base[v.split("/")[1]], o):
            add(oracle, v, detail)
    pairs = [(a, b) for a in variants for b in variants if a < b and (a.split("/")[0] == b.split("/")[0]) != (a.split("/")[1] == b.split("/")[1])]
    for a, b in pairs:
        kind = "saver_diff" if a.split("/")[1] == b.split("/")[1] else "sync_async_diff"
        if obs[a]["fired"] != obs[b]["fired"]:
            add(f"{kind}:fired", f"{a} vs {b}", (obs[a]["fired"], obs[b]["fired"]))
            continue
        # background saves make timing part of the observation under "async"
        fields = ("complete", "final", "surfaced") if case.durability == "async" else CROSS_FIELDS
        for k in fields:
            if obs[a][k] != obs[b][k]:
                add(f"{kind}:{k}", f"{a} vs {b}", (obs[a][k], obs[b][k]))
    return divs


def stable(case: Case, sig: str, runs: int = 20) -> int:
    """How many of `runs` reruns show `sig`; half of them with a tiny switch interval."""
    old, hits = sys.getswitchinterval(), 0
    try:
        for i in range(runs):
            sys.setswitchinterval(1e-6 if i % 2 else old)
            hits += sig in check(case)
    finally:
        sys.setswitchinterval(old)
    return hits
