"""Replay one TLC counterexample (dropped_write_error.json) on the installed langgraph.

    python replay/replay.py            the trace as TLC wrote it
    python replay/replay.py nofault    control: the save that should fail is let through
    python replay/replay.py nospec     control: the trace claims the caller sees the write error
    python replay/replay.py chained    control: langgraph patched to chain the write error
    --delay 100                        wait 100 ms before every reading of the state

The script forces the order of the trace. It holds node a, node b, the save of a's output, the
caller's thread where the runner decides to stop, and the same thread where it enters
BackgroundExecutor.__exit__. Each is let go by the action that needs it. Two of these holds wrap
private functions of langgraph; the wrappers only wait and record. So a pass says that langgraph
can take these steps and ends as the model says, not that it takes them in this order by itself:
left alone, the runner may stop before the save has failed.
"""
import argparse
import json
import operator
import sys
import threading
import time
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
    """Records the save of each node's output, and holds a's until the trace says how it ends."""

    def __init__(self):
        super().__init__()
        self.submitted, self.gate, self.ended = threading.Event(), threading.Event(), threading.Event()
        self.refuse, self.saves, self.error_saves = False, {}, []

    def put_writes(self, config, writes, task_id, task_path=""):
        node = task_path.split(", ")[-1]
        if all(channel.startswith("__") for channel, _ in writes):
            self.error_saves.append(node)  # the spec leaves out the ERROR write of a node like b
            return super().put_writes(config, writes, task_id, task_path)
        self.saves[node] = "submitted"
        if node == "a":
            self.submitted.set()
            self.gate.wait(WAIT)
            if self.refuse:
                self.saves[node] = "failed"
                self.ended.set()
                raise OSError("save refused")
        super().put_writes(config, writes, task_id, task_path)
        self.saves[node] = "durable"
        if node == "a":
            self.ended.set()


class Library:
    """The mapping: how to make each action happen, and how to read the variables."""

    def __init__(self, fault=True, chained=False):
        self.fault, self.chained = fault, chained
        self.saver, self.error = Saver(), None
        self.entered = {n: threading.Event() for n in "ab"}
        self.go = {n: threading.Event() for n in "ab"}
        self.left = {n: threading.Event() for n in "ab"}
        self.runs = {"a": 0, "b": 0}
        self.ts = {"a": "todo", "b": "todo"}
        self.stop_decided, self.stop_gate = threading.Event(), threading.Event()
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
            self.go[n].wait(WAIT)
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
        self.originals = _runner._should_stop_others, _executor.BackgroundExecutor.__exit__
        should_stop, leave = self.originals

        def held_should_stop(done, **kwargs):
            stop = should_stop(done, **kwargs)
            if stop and threading.current_thread() is self.caller:
                self.stop_decided.set()
                self.stop_gate.wait(WAIT)
            return stop

        def held_exit(executor, exc_type, exc, tb):
            if exc is None or threading.current_thread() is not self.caller:
                return leave(executor, exc_type, exc, tb)
            self.exit_entered.set()
            self.exit_gate.wait(WAIT)
            futures = list(executor.tasks)
            result = leave(executor, exc_type, exc, tb)
            if self.chained:
                for f in futures:
                    if not f.cancelled() and isinstance(f.exception(), OSError):
                        exc.__cause__ = f.exception()
            return result

        _runner._should_stop_others = held_should_stop
        _executor.BackgroundExecutor.__exit__ = held_exit
        self.caller.start()
        return self

    def __exit__(self, *exc_info):
        for gate in (*self.go.values(), self.saver.gate, self.stop_gate, self.exit_gate):
            gate.set()
        self.caller.join(WAIT)
        _runner._should_stop_others, _executor.BackgroundExecutor.__exit__ = self.originals

    # Actions: each returns True once the library was seen to take the step.

    def Init(self):
        return all(e.wait(WAIT) for e in self.entered.values())

    def RunNode(self, n):
        self.go[n].set()
        return self.left[n].wait(WAIT) and self.saver.submitted.wait(WAIT)

    def NodeRaises(self, n):
        self.go[n].set()
        return self.left[n].wait(WAIT)

    def WriteFails(self, x):
        if x != ["a", "task"]:
            return False
        self.saver.refuse = self.fault
        self.saver.gate.set()
        return self.saver.ended.wait(WAIT)

    def StepStops(self):
        if not self.stop_decided.wait(WAIT):
            return False
        self.stop_gate.set()
        return self.exit_entered.wait(WAIT)

    def StepErrs(self):
        self.exit_gate.set()
        self.caller.join(WAIT)
        return not self.caller.is_alive()

    def state(self):
        saves = {n: self.saver.saves.get(n, "none") for n in "ab"}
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

    def seen(self):
        """Which error the caller can reach, by cause and context."""
        found, todo = [], [self.error]
        while todo:
            e = todo.pop()
            if e is not None and not any(e is f for f in found):
                found.append(e)
                todo += [e.__cause__, e.__context__]
        if any(isinstance(e, OSError) for e in found):
            return "write"
        return "node" if any(isinstance(e, RuntimeError) for e in found) else "none"


def replay(mode="trace", delay=0):
    path = Path(__file__).parent / "dropped_write_error.json"
    trace = json.loads(path.read_text())["counterexample"]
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
