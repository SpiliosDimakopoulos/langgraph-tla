"""Replay one TLC counterexample (dropped_write_error.json) on the installed langgraph.

    python replay/replay.py            the trace as TLC wrote it
    python replay/replay.py nofault    control: the save that should fail is let through
    python replay/replay.py nospec     control: the trace claims the caller sees the write error
    python replay/replay.py chained    control: langgraph patched to chain the write error
    --delay 100                        wait 100 ms before every reading of the state

The script forces the order of the trace. It holds node a, node b, the save of a's output, the
caller's thread before the runner looks whether to stop, and the same thread where it enters
BackgroundExecutor.__exit__. Each is let go by the action that needs it. The last two holds wrap
private functions of langgraph, and a third wrapper keeps the futures of the saves; except in
the chained control, they only wait and record. So a pass says that langgraph
can take these steps and ends as the model says, not that it takes them in this order by itself:
left alone, the runner may stop before the save has failed.
"""
import argparse
import json
import operator
import sys
import threading
import time
from concurrent import futures
from importlib.metadata import version
from pathlib import Path
from typing import Annotated, TypedDict

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END, START, StateGraph
from langgraph.pregel import _executor, _runner

WAIT = 10
CFG = {"configurable": {"thread_id": "t"}}
NOT_COMPARED = {
    "flaked": "bookkeeping of the model; that b raised is compared in ts",
    "crashed": "no crash in this trace, and the script cannot make one",
    "hruns": "no node here has an error handler",
}


class State(TypedDict):
    log: Annotated[list, operator.add]


class Saver(InMemorySaver):
    """Holds the save of a's output until the trace says how it ends."""

    def __init__(self):
        super().__init__()
        self.gate, self.refuse, self.error_saves = threading.Event(), False, []

    def put_writes(self, config, writes, task_id, task_path=""):
        node = task_path.split(", ")[-1]
        if is_error(writes):
            self.error_saves.append(node)  # the spec leaves out the ERROR write of a node like b
        elif node == "a":
            self.gate.wait()
            if self.refuse:
                raise OSError("save refused")
        super().put_writes(config, writes, task_id, task_path)


def is_error(writes):
    return all(channel.startswith("__") for channel, _ in writes)


class Library:
    """The mapping: how to make each action happen, and how to read the variables."""

    def __init__(self, fault=True, chained=False):
        self.fault, self.chained = fault, chained
        self.saver, self.error = Saver(), None
        self.saves, self.submitted = {}, threading.Event()  # langgraph's futures, by node
        self.entered = {n: threading.Event() for n in "ab"}
        self.go = {n: threading.Event() for n in "ab"}
        self.left = {n: threading.Event() for n in "ab"}
        self.runs = {"a": 0, "b": 0}
        self.ts = {"a": "todo", "b": "todo"}
        self.stop_reached, self.stop_gate = threading.Event(), threading.Event()
        self.exit_entered, self.exit_gate = threading.Event(), threading.Event()
        g = StateGraph(State)
        for n in "ab":
            g.add_node(n, self.node(n))
            g.add_edge(START, n)
            g.add_edge(n, END)
        self.graph = g.compile(checkpointer=self.saver)
        self.caller = threading.Thread(target=self.invoke, daemon=True)

    def node(self, n):
        def run(state):
            self.entered[n].set()
            self.go[n].wait()
            try:
                if n == "b":
                    self.ts[n] = "raised"
                    raise RuntimeError("b failed")
                self.runs[n] += 1
                self.ts[n] = "ok"
                return {"log": [n]}
            finally:
                self.left[n].set()
        return run

    def invoke(self):
        try:
            self.graph.invoke({"log": []}, CFG, durability="sync")
        except Exception as e:
            self.error = e

    def __enter__(self):
        executor_class = _executor.BackgroundExecutor
        self.originals = _runner._should_stop_others, executor_class.__exit__, executor_class.submit
        should_stop, leave, submit = self.originals

        def held_should_stop(done, **kwargs):
            failed = any(not f.cancelled() and f.exception() for f in done)
            if failed and threading.current_thread() is self.caller:
                self.stop_reached.set()
                self.stop_gate.wait()
            return should_stop(done, **kwargs)

        def held_exit(executor, exc_type, exc, tb):
            if exc is None or threading.current_thread() is not self.caller:
                return leave(executor, exc_type, exc, tb)
            self.exit_entered.set()
            self.exit_gate.wait()
            result = leave(executor, exc_type, exc, tb)
            if self.chained:
                exc.__cause__ = self.saves["a"].exception()
            return result

        def kept_submit(executor, fn, *args, **kwargs):
            future = submit(executor, fn, *args, **kwargs)
            if getattr(fn, "__func__", None) is Saver.put_writes and not is_error(args[1]):
                node = args[3].split(", ")[-1]
                self.saves[node] = future
                if node == "a":
                    self.submitted.set()
            return future

        _runner._should_stop_others = held_should_stop
        executor_class.__exit__, executor_class.submit = held_exit, kept_submit
        self.caller.start()
        return self

    def __exit__(self, *exc_info):
        for gate in (*self.go.values(), self.saver.gate, self.stop_gate, self.exit_gate):
            gate.set()
        self.caller.join(WAIT)
        executor_class = _executor.BackgroundExecutor
        _runner._should_stop_others, executor_class.__exit__, executor_class.submit = self.originals

    # Actions: each returns True once the library was seen to take the step.

    def Init(self):
        return all(e.wait(WAIT) for e in self.entered.values())

    def RunNode(self, n):
        self.go[n].set()
        return self.left[n].wait(WAIT) and self.submitted.wait(WAIT)

    def NodeRaises(self, n):
        self.go[n].set()
        return self.left[n].wait(WAIT)

    def WriteFails(self, x):
        if x != ["a", "task"]:
            return False
        self.saver.refuse = self.fault
        self.saver.gate.set()
        futures.wait([self.saves["a"]], WAIT)
        return self.saves["a"].done()

    def StepStops(self):
        if not self.stop_reached.wait(WAIT):
            return False
        self.stop_gate.set()
        return self.exit_entered.wait(WAIT)

    def StepErrs(self):
        self.exit_gate.set()
        self.caller.join(WAIT)
        return not self.caller.is_alive()

    def state(self):
        saves = {n: self.save(n) for n in "ab"}
        if not self.caller.is_alive():
            status = "erred" if self.error else "done"
        else:
            status = "stopping" if self.exit_entered.is_set() else "running"
        # Checkpoint -1 holds the input, 0 is the one the step starts from, 1 comes after the step.
        step = self.saver.get_tuple(CFG).metadata["step"]
        return {
            "status": status,
            "ts": dict(self.ts),
            "wr": {f'<<"{n}", "task">>': s for n, s in saves.items()},
            "ckpt": "after" if step >= 1 else "input",
            "seen": self.seen(),
            "runs": dict(self.runs),
            "writeFailed": "failed" in saves.values(),
        }

    def save(self, n):
        """How langgraph's own future for the save of n's output stands."""
        if n not in self.saves:
            return "none"
        if not self.saves[n].done():
            return "submitted"
        return "failed" if self.saves[n].exception() else "durable"

    def seen(self):
        """Which error the caller can reach, by cause and context."""
        found, todo = [], [self.error]
        while todo:
            e = todo.pop()
            if e is not None and not any(e is f for f in found):
                found.append(e)
                todo += [e.__cause__, e.__context__]
        if "a" in self.saves and any(e is self.saves["a"].exception() for e in found):
            return "write"
        return "node" if any(isinstance(e, RuntimeError) for e in found) else "none"


def replay(mode="trace", delay=0):
    path = Path(__file__).parent / "dropped_write_error.json"
    trace = json.loads(path.read_text())["counterexample"]
    print("langgraph", version("langgraph"))
    steps = [("Init", {}, *trace["state"][0])]
    steps += [(a["name"], a.get("context", {}), *after) for _, a, after in trace["action"]]
    if mode == "nospec":
        steps[-1][3]["seen"] = "write"
    with Library(fault=mode != "nofault", chained=mode == "chained") as lib:
        for name, args, k, want in steps:
            if not getattr(lib, name)(*args.values()):
                return f"NOT CONTROLLABLE at step {k}: {name}"
            time.sleep(delay / 1000)
            got = lib.state()
            assert set(want) == set(got) | set(NOT_COMPARED)
            diff = [f"{v} model={want[v]} library={got[v]}" for v in got if want[v] != got[v]]
            print(k, name, *args.values(), "differs" if diff else "agrees")
            if diff:
                return f"DIVERGED at step {k}: " + ", ".join(diff)
        print("compared after every step:", ", ".join(got))
        for v, why in NOT_COMPARED.items():
            print(f"not compared: {v} ({why})")
        print("not in the model: the save of the ERROR write of", ", ".join(lib.saver.error_saves) or "no node")
        return f"REPRODUCED: the caller got {lib.error!r}"


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", nargs="?", default="trace", choices=["trace", "nofault", "nospec", "chained"])
    parser.add_argument("--delay", type=float, default=0, help="milliseconds before every reading")
    options = parser.parse_args()
    result = replay(options.mode, options.delay)
    print(result)
    sys.exit(not result.startswith("REPRODUCED"))
