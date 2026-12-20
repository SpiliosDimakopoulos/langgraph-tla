"""ValkeySaver.put pushes the checkpoint id onto the thread's list on every call. A put
sent again (its reply was lost to a timeout, and the caller or the client retried)
lists the same checkpoint twice: list() yields it twice and list(limit=2) hides the
checkpoint before it. AsyncValkeySaver.aput does the same. InMemorySaver lists it once.

Run against valkey:  VALKEY_URL=valkey://localhost:6380
langgraph-checkpoint-aws 1.3.2. Prints what the .txt next to it holds.
"""
import asyncio
import os
from uuid import uuid4

from langgraph.checkpoint.base import empty_checkpoint
from langgraph.checkpoint.memory import InMemorySaver
from langgraph_checkpoint_aws import AsyncValkeySaver, ValkeySaver

URL = os.environ["VALKEY_URL"]


def checkpoints():
    c1, c2 = empty_checkpoint(), empty_checkpoint()
    return c1, c2, {c1["id"]: "c1", c2["id"]: "c2"}


def show(name, listed, names):
    print(f"{name:24}", [names[t.config["configurable"]["checkpoint_id"]] for t in listed])


def run_sync(name, saver):
    c1, c2, names = checkpoints()
    cfg = {"configurable": {"thread_id": uuid4().hex, "checkpoint_ns": ""}}
    after_c1 = saver.put(cfg, c1, {"step": 0}, {})
    saver.put(after_c1, c2, {"step": 1}, {})
    saver.put(after_c1, c2, {"step": 1}, {})  # the same put, sent again
    show(name, saver.list(cfg), names)
    show(name + " limit=2", saver.list(cfg, limit=2), names)


async def run_async(name, saver):
    c1, c2, names = checkpoints()
    cfg = {"configurable": {"thread_id": uuid4().hex, "checkpoint_ns": ""}}
    after_c1 = await saver.aput(cfg, c1, {"step": 0}, {})
    await saver.aput(after_c1, c2, {"step": 1}, {})
    await saver.aput(after_c1, c2, {"step": 1}, {})
    show(name, [t async for t in saver.alist(cfg)], names)
    show(name + " limit=2", [t async for t in saver.alist(cfg, limit=2)], names)


async def main():
    run_sync("InMemorySaver", InMemorySaver())
    with ValkeySaver.from_conn_string(URL) as saver:
        run_sync("ValkeySaver", saver)
    async with AsyncValkeySaver.from_conn_string(URL) as saver:
        await run_async("AsyncValkeySaver", saver)


asyncio.run(main())
