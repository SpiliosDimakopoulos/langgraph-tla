"""Graph specs, Hypothesis strategies and the builder that turns a spec into a
compiled StateGraph whose nodes log every execution to a Ctx."""
from __future__ import annotations

import operator
import threading
from dataclasses import dataclass
from typing import Annotated

from hypothesis import strategies as st
from typing_extensions import TypedDict

from langgraph.graph import END, START, StateGraph
from langgraph.types import RetryPolicy, Send, interrupt

from .proxy import Fault, _strings

OPTIONAL = ("lv", "flaky", "handled", "retry", "cond", "send", "join", "interrupt", "sub")


class State(TypedDict, total=False):
    log: Annotated[list, operator.add]
    sub: Annotated[list, operator.add]
    x0: str
    x1: str
    x2: str
    x3: str
    x4: str


class SubState(TypedDict, total=False):
    sub: Annotated[list, operator.add]


@dataclass(frozen=True)
class Node:
    name: str
    kind: str = "plain"  # plain flaky handled retry interrupt sub
    lv: bool = False


@dataclass(frozen=True)
class Spec:
    layers: tuple  # tuple[tuple[Node, ...], ...]
    edges: tuple = ()  # one per layer boundary: static join cond send

    def nodes(self):
        return [n for layer in self.layers for n in layer]


@dataclass(frozen=True)
class Case:
    spec: Spec
    fault: Fault
    durability: str


class Ctx:
    """Side-effect log of one thread across all its resume attempts."""

    def __init__(self) -> None:
        self.events: list = []
        self.lock = threading.Lock()
        self.raised: set = set()

    def ev(self, *e) -> None:
        with self.lock:
            self.events.append(e)

    def first(self, tok: str) -> bool:
        with self.lock:
            if tok in self.raised:
                return False
            self.raised.add(tok)
            return True

    def saved(self, e) -> None:
        _, method, ns, task_id, writes, ckpt = e
        if method == "put":
            self.ev("put", ns, ckpt)
            return
        toks = set()
        for c, v in writes:
            if c in ("log", "sub"):
                _strings(v, toks)
        self.ev("writes", ns, tuple(sorted(c for c, _ in writes)), tuple(sorted(toks)), ckpt)


def _body(node: Node, ctx: Ctx):
    name, kind = node.name, node.kind

    def fn(state):
        tok = f"{name}@{state['arg']}" if "arg" in state else name
        ctx.ev("start", tok)
        if kind in ("flaky", "retry") and ctx.first(tok):
            raise ValueError(tok)
        if kind == "handled":
            raise ValueError(tok)
        if kind == "interrupt":
            interrupt(tok)
        ctx.ev("done", tok)
        out = {"log": [tok]}
        if node.lv and "arg" not in state:
            out["x" + name[1:]] = tok
        return out

    fn.__name__ = name
    return fn


def _handler(node: Node, ctx: Ctx):
    tok = "h:" + node.name

    def h(state):
        ctx.ev("start", tok)
        ctx.ev("done", tok)
        return {"log": [tok]}

    return h


def _subgraph(node: Node, ctx: Ctx):
    def mk(i):
        tok = f"{node.name}.s{i}"

        def s(state):
            ctx.ev("start", tok)
            ctx.ev("done", tok)
            return {"sub": [tok]}

        return s

    g = StateGraph(SubState)
    g.add_node("s0", mk(0))
    g.add_node("s1", mk(1))
    g.add_edge(START, "s0")
    g.add_edge("s0", "s1")
    g.add_edge("s1", END)
    return g.compile()


def build(spec: Spec, checkpointer, ctx: Ctx):
    g = StateGraph(State)
    for n in spec.nodes():
        if n.kind == "sub":
            g.add_node(n.name, _subgraph(n, ctx))
        elif n.kind == "handled":
            g.add_node(n.name, _body(n, ctx), error_handler=_handler(n, ctx))
        elif n.kind == "retry":
            policy = RetryPolicy(
                initial_interval=0.001, max_attempts=3, jitter=False, retry_on=ValueError
            )
            g.add_node(n.name, _body(n, ctx), retry_policy=policy)
        else:
            g.add_node(n.name, _body(n, ctx))
    for n in spec.layers[0]:
        g.add_edge(START, n.name)
    for i, kind in enumerate(spec.edges):
        src = [n.name for n in spec.layers[i]]
        dst = [n.name for n in spec.layers[i + 1]]
        if kind == "static":
            for a in src:
                for b in dst:
                    g.add_edge(a, b)
        elif kind == "join":
            for b in dst:
                g.add_edge(src, b)
        elif kind == "cond":
            g.add_conditional_edges(src[0], lambda s, dst=dst: list(dst), dst)
        elif kind == "send":
            g.add_conditional_edges(
                src[0], lambda s, dst=dst: [Send(b, {"arg": j}) for b in dst for j in (0, 1)], dst
            )
        else:
            raise ValueError(kind)
    for n in spec.layers[-1]:
        g.add_edge(n.name, END)
    return g.compile(checkpointer=checkpointer)


# strategies ---------------------------------------------------------------


@st.composite
def specs(draw, feats: frozenset):
    kinds = ["plain"] + [k for k in ("flaky", "handled", "retry", "interrupt", "sub") if k in feats]
    edge_kinds = ["static"] + [k for k in ("join", "cond", "send") if k in feats]
    total = draw(st.integers(2, 5))
    layers, i = [], 0
    while i < total:
        width = draw(st.integers(1, min(3, total - i)))
        layer = []
        for _ in range(width):
            kind = draw(st.sampled_from(kinds))
            lv = draw(st.booleans()) if "lv" in feats and kind != "sub" else False
            layer.append(Node(f"n{i}", kind, lv))
            i += 1
        layers.append(tuple(layer))
    edges = []
    for k in range(len(layers) - 1):
        e = draw(st.sampled_from(edge_kinds))
        # a Send target gets a private input, so keep it a plain function
        # and never chain two Send hops: tokens would no longer be unique
        if e == "send" and (any(n.kind == "sub" for n in layers[k + 1]) or (edges and edges[-1] == "send")):
            e = "static"
        edges.append(e)
    return Spec(tuple(layers), tuple(edges))


def _tokens(spec: Spec) -> list:
    out = []
    for li, layer in enumerate(spec.layers):
        sent = li > 0 and spec.edges[li - 1] == "send"
        for n in layer:
            out.extend([f"{n.name}@0", f"{n.name}@1"] if sent else [n.name])
            if n.kind == "handled":
                out.append("h:" + n.name)
            if n.kind == "sub":
                out.extend([f"{n.name}.s0", f"{n.name}.s1"])
    return out


@st.composite
def cases(draw, feats: frozenset):
    spec = draw(specs(feats))
    method = draw(st.sampled_from(["put_writes", "put_writes", "put", "get_tuple"]))
    if method == "put_writes":
        preds = ["any", "chan:log"] + ["node:" + t for t in _tokens(spec)]
        if feats & {"flaky", "handled", "retry"}:
            preds.append("chan:__error__")
        if "handled" in feats:
            preds.append("chan:__error_source_node__")
        if "interrupt" in feats:
            preds += ["chan:__interrupt__", "chan:__resume__"]
        pred = draw(st.sampled_from(preds))
    else:
        pred = "any"
    fault = Fault(
        draw(st.sampled_from(["fail", "crash", "ack_lost"])), method, pred, draw(st.integers(0, 3))
    )
    return Case(spec, fault, draw(st.sampled_from(["sync", "async", "exit"])))
