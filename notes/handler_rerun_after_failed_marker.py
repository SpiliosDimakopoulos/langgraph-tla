"""Does the handler run twice when the marker write failed and the step erred?

Graph of #9002 (a fails into handler h, b fails once), sync durability, the
first put_writes carrying ERROR_SOURCE_NODE fails. The marker is not saved,
so a resume runs a again and reaches schedule_error_handler, which hands a
handler task its saved writes back (_loop.py L1876-1877); the resume path of
#9002 (_resume_error_handlers_if_applicable, L890-955) does not.

Result on 1.3.5 (handler_rerun_after_failed_marker.txt): yes, h runs twice,
with and without the #9034 patch. The handler task does get its saved write
back, but the runner submits a freshly scheduled handler without looking at
its writes (_runner.py L316-334). The first run raises only b's error; the
failed marker write is not reported.

Run from the repo root: python notes/handler_rerun_after_failed_marker.py
"""
import sys

sys.path.insert(0, "tests")
from faults import FailWritesSaver  # noqa: E402
from graphs import assert_pinned, handler_graph  # noqa: E402
from patches import fix_9034  # noqa: E402

MARKER = "__error_source_node__"


def run(label):
    calls = {"a": 0, "h": 0, "b": 0}
    saver = FailWritesSaver(MARKER)
    graph = handler_graph(calls, saver)
    cfg = {"configurable": {"thread_id": "t"}}
    try:
        graph.invoke({"log": []}, cfg, durability="sync")
    except Exception as e:
        first = type(e).__name__
    saved = sorted({c for _, c, _ in saver.get_tuple(cfg).pending_writes})
    after_first = dict(calls)
    out = graph.invoke(None, cfg, durability="sync")
    print(f"{label}: first run raised {first}, calls {after_first}, saved writes {saved}")
    print(f"{label}: after resume calls {calls}, log {out['log']}")


assert_pinned()
run("1.3.5")
with fix_9034():
    run("1.3.5 + #9034")
