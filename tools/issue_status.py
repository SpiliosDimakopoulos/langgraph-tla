"""Count what happened to filed reports; write outcomes.json, a log line and a summary.

usage: issue_status.py --rows ROWS.json --out DIR [--summary FILE]
                          [--results DIR] [--notify-cmd CMD] [--offline]

A row counts as filed when it has "issue" (a number). For each filed row,
`gh issue view` (read-only) gives its state:
  closed + COMPLETED   -> closed_completed
  closed + NOT_PLANNED -> not_planned
  open, no comment from anyone but the author for 14 days -> no_answer_14d
fixed_upstream is kept from the previous outcomes.json (set by hand until a
reader of the nightly run against the latest release exists).
--offline skips gh and the notify command.
"""
import argparse
import datetime as dt
import json
import pathlib
import shlex
import subprocess
import sys

REPO = "langchain-ai/langgraph"
NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0)


def gh_state(n):
    out = subprocess.run(
        ["gh", "issue", "view", str(n), "-R", REPO, "--json",
         "state,stateReason,createdAt,author,comments"],
        capture_output=True, text=True, encoding="utf-8", creationflags=NO_WINDOW, timeout=60)
    if out.returncode:
        return None
    return json.loads(out.stdout)


def classify(info, now):
    if info["state"] == "CLOSED":
        return "closed_completed" if info.get("stateReason") == "COMPLETED" else "not_planned"
    author = info["author"]["login"]
    others = [c for c in info.get("comments", []) if c["author"]["login"] != author]
    created = dt.datetime.fromisoformat(info["createdAt"].replace("Z", "+00:00"))
    if not others and now - created >= dt.timedelta(days=14):
        return "no_answer_14d"
    return "open"


def tlc_counts(results):
    viol = ok = 0
    for f in sorted(pathlib.Path(results).glob("tlc_*.out")):
        t = f.read_text(encoding="utf-8", errors="replace")
        viol += "is violated" in t
        ok += "No error has been found" in t
    return viol, ok


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--summary")
    ap.add_argument("--results", default=str(pathlib.Path(__file__).resolve().parent.parent / "results"))
    ap.add_argument("--notify-cmd")
    ap.add_argument("--offline", action="store_true")
    a = ap.parse_args(argv)

    rows = json.loads(pathlib.Path(a.rows).read_text(encoding="utf-8"))
    out = pathlib.Path(a.out)
    prev_file = out / "outcomes.json"
    prev = json.loads(prev_file.read_text(encoding="utf-8")) if prev_file.exists() else {}
    now = dt.datetime.now(dt.timezone.utc)

    counts = {"filed": 0, "closed_completed": 0, "not_planned": 0, "no_answer_14d": 0,
              "fixed_upstream": int(prev.get("fixed_upstream", 0))}
    per_row = {}
    for r in rows:
        if not r.get("issue"):
            per_row[r["slug"]] = r["status"]
            continue
        counts["filed"] += 1
        state = "filed (offline)" if a.offline else None
        if not a.offline:
            info = gh_state(r["issue"])
            state = classify(info, now) if info else "gh error"
            if state in counts:
                counts[state] += 1
        per_row[r["slug"]] = state

    drafts = sum(r["status"] == "draft" for r in rows)
    named = sum(r["status"] == "named_only" for r in rows)
    viol, ok = tlc_counts(a.results) if pathlib.Path(a.results).is_dir() else (0, 0)
    data = dict(counts, rows=per_row, drafts=drafts, named_only=named,
                tlc_violated=viol, tlc_no_error=ok, at=now.isoformat(timespec="seconds"))
    prev_file.write_text(json.dumps(data, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")

    line = (f"langgraph-tla: TLC {viol} παραβιάσεις / {ok} χωρίς σφάλμα, "
            f"{drafts} κείμενα έτοιμα, {named} ήδη γνωστά, "
            f"{counts['filed']} κατατέθηκαν, {counts['closed_completed']} διορθώθηκαν")
    with open(out / "outcomes.log", "a", encoding="utf-8") as f:
        f.write(f"{now.date().isoformat()} {line}\n")
    if a.summary:
        pathlib.Path(a.summary).write_text(line + "\n", encoding="utf-8")
    if a.notify_cmd and not a.offline:
        subprocess.run(shlex.split(a.notify_cmd, posix=False) + [line],
                       creationflags=NO_WINDOW, timeout=60)
    if sys.stdout:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        print(line)
    return 0


if __name__ == "__main__":
    sys.exit(main())
