"""Mirror of test_repro_9002 with the handler's saved writes given back (PR #9034)."""
from langgraph.checkpoint.memory import InMemorySaver

from graphs import assert_pinned, handler_graph
from patches import fix_9034


def test_fixed_9002():
    assert_pinned()
    calls = {"a": 0, "h": 0, "b": 0}
    with fix_9034():
        graph = handler_graph(calls, InMemorySaver())
        cfg = {"configurable": {"thread_id": "t1"}}
        try:
            graph.invoke({"log": []}, cfg)
        except RuntimeError:
            pass
        out = graph.invoke(None, cfg)
    assert calls["h"] == 1
    assert out["log"].count("h#1") == 1
