"""#9002: an error handler that already succeeded runs again on resume.

TLC trace (results/tlc_9002.out), HandlerNotRerun violated: NodeFails(a) ->
HandlerRuns(a) -> NodeRaises(b) -> WriteDurable(a, task) -> WriteDurable(a,
handler) -> StepStops -> StepErrs -> Resume -> HandlerRuns(a). On resume
_resume_error_handlers_if_applicable (_loop.py L936-955) prepares a fresh
handler task and never gives it back its saved writes. The graph is the one
from the issue.
"""
from langgraph.checkpoint.memory import InMemorySaver

from graphs import handler_graph


def test_repro_9002():
    calls = {"a": 0, "h": 0, "b": 0}
    graph = handler_graph(calls, InMemorySaver())
    cfg = {"configurable": {"thread_id": "t1"}}
    try:
        graph.invoke({"log": []}, cfg)
    except RuntimeError:
        pass
    assert calls["h"] == 1
    out = graph.invoke(None, cfg)
    assert calls["h"] == 2
    assert "h#2" in out["log"]
