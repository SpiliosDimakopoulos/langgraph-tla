"""results/crashpoints.json -> results/table.md (observed vs documented).

The table is the memory saver's. Every other saver that has a
results/crashpoints_<saver>.json gets its row count and only the fields where
one of its runs differs from the memory run of the same cell.
"""
import json
import pathlib

ROOT = pathlib.Path(__file__).resolve().parent.parent
SRC = ROOT / "results" / "crashpoints.json"
OTHER_SAVERS = ("sqlite", "postgres")
# The error the dying process raised: a race between its own threads, and no caller outlives it.
NOT_COMPARED = {"first_errors"}
DST = ROOT / "results" / "table.md"

DOCS = {
    "sync": "https://docs.langchain.com/oss/python/langgraph/durable-execution#durability-modes",
    "async": "https://docs.langchain.com/oss/python/langgraph/durable-execution#durability-modes",
    "exit": "https://docs.langchain.com/oss/python/langgraph/durable-execution#durability-modes",
}
PENDING = "https://docs.langchain.com/oss/python/langgraph/persistence#pending-writes"

# The counted node's own output write, where it can be told apart from others.
OUTPUT_WRITE = {"charge": "put_writes:charges"}


def bound(graph, cell, calls):
    """Most runs of the counted node the docs allow for this cell.

    One run, plus one re-run per crash unless the node's output write was
    saved before the crash (pending writes are not re-run).
    """
    if cell["fault"] != "crash":
        return 1
    out = OUTPUT_WRITE.get(graph)
    if out and out in calls[: cell["k"]]:
        return 1
    return 2


def rows(data):
    for key in sorted(data, key=lambda s: (["sync", "async", "exit"].index(s.split("/")[1]), s)):
        graph, mode, fault = key.split("/")
        calls = data[key]["baseline"]["calls"]
        for c in data[key]["cells"]:
            if not c.get("reached"):
                continue
            b = bound(graph, c, calls)
            eff = c["effects"]
            errs = c.get("errors", c.get("first_errors", [])) + c.get("resume_errors", [])
            if fault == "crash":
                seen = "crash"
                before = c["effects_before_crash"]
                over = eff > b
                verdict = "differs" if over else "agrees"
                issue = "#9002" if over and graph == "handler" else ("#8039" if over else "no issue")
            else:
                seen = "yes" if "WriteFailed" in errs else "no"
                before = "-"
                over = eff > b
                verdict = "differs" if (over or seen == "no") else "agrees"
                parts = (["#9002"] if over else []) + (["unsurfaced write: no issue"] if seen == "no" else [])
                issue = "; ".join(parts) or "-"
            if not c.get("completed"):
                verdict = "incomplete"
            yield (f"| {mode} | {graph} | {fault} | {c['k']} | `{c['call']}` | {before} | {eff} | {b} "
                   f"| {seen} | {verdict} | {issue} |")


def differences(saver, data, memory):
    for key in sorted(memory):
        graph, mode, _ = key.split("/")
        pairs = zip([memory[key]["baseline"]] + memory[key]["cells"],
                    [data[key]["baseline"]] + data[key]["cells"])
        for m, d in pairs:
            for field in sorted((set(m) | set(d)) - NOT_COMPARED):
                if m.get(field) != d.get(field):
                    yield (f"| {saver} | {mode} | {graph} | {m['fault']} | {m['k']} | {field} "
                           f"| `{m.get(field)}` | `{d.get(field)}` |")


def other_savers(memory, count):
    counts = [f"memory {count}"]
    diff = []
    for saver in OTHER_SAVERS:
        src = SRC.with_name(f"crashpoints_{saver}.json")
        if src.exists():
            data = json.loads(src.read_text(encoding="utf-8"))
            counts.append(f"{saver} {len(list(rows(data)))}")
            diff += list(differences(saver, data, memory))
    return [
        "",
        "## Other savers",
        "",
        "The same enumeration on SqliteSaver (`results/crashpoints_sqlite.json`) and, where",
        "POSTGRES_URL is set, PostgresSaver (`results/crashpoints_postgres.json`). Every run",
        "takes its saver calls and node runs in the order the memory saver took them",
        "(tests/crashpoints.py), so a difference here is the saver's, not the schedule's.",
        "",
        f"Rows per saver: {', '.join(counts)}.",
        "",
        "One line per recorded field that differs from the memory run of the same cell",
        "(fault `none` is the unfaulted run). The error the dying process raised",
        "(`first_errors`) is not compared: which of its threads fails first is a race.",
        "",
        "| saver | mode | graph | fault | k | field | memory | saver |",
        "|---|---|---|---|---|---|---|---|",
    ] + (diff or ["| - | - | - | - | - | no difference | - | - |"])


def main():
    data = json.loads(SRC.read_text(encoding="utf-8"))
    body = list(rows(data))
    head = [
        "# Crash and write-failure points on langgraph 1.3.5",
        "",
        "Generated by `tools/make_table.py` from `results/crashpoints.json`",
        "(`pytest tests/test_crashpoints.py`). One row per saver call k of one run:",
        "`crash` = the process dies when call k starts and a fresh process resumes from what",
        "was saved; `fail` = put_writes call k raises once and the same process carries on",
        "(a failing put is out of scope here; tests/test_repro_8039_write_failure.py covers it).",
        "",
        "- effects: runs of the counted node (charge graph: `charge`; handler graph: the error",
        "  handler `h`), before the crash and in total after resuming.",
        "- allowed: the most runs the docs allow. Durability modes: "
        f"{DOCS['sync']} ; pending writes are not re-run: {PENDING}. With one crash a node may",
        "  run twice unless its own output write was saved first. Without a crash, once.",
        "- error seen: whether the failed write ever reached the caller.",
        "- 'incomplete' marks a row whose resume never finished (none on this run).",
        "- 'differs' marks a row where the run went past the allowed count or a failed write",
        "  never surfaced. The column issue names the existing report that covers it.",
        "",
        "| mode | graph | fault | k | call | effects before | effects | allowed | error seen | verdict | issue |",
        "|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    tail = other_savers(data, len(body))
    DST.write_text("\n".join(head + body + tail) + "\n", encoding="utf-8")
    print(f"{len(body)} rows -> results/table.md")


if __name__ == "__main__":
    main()
