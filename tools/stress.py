"""Repeat the crash-point enumeration and the forced-schedule tests under thread stress.

    python tools/stress.py [-n 1000] [--savers memory sqlite] [--free]

sys.setswitchinterval(1e-6) makes the interpreter switch threads about 5000
times more often than its default, so an order that only holds by timing
breaks within a few runs. Every run of a fault id must give the same record,
byte for byte, as its first run, and every test must pass every time.

--free drops the in_submission_order schedule (tests/crashpoints.py) and lets
the saver calls start when the thread pool starts them. The ids whose records
then differ are orders langgraph leaves open, not harness faults.

Not part of CI: 1,000 rounds on the memory saver take a few minutes.
"""
import argparse
import collections
import contextlib
import json
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent / "tests"))

import test_fixed_8115  # noqa: E402
import test_fixed_9002  # noqa: E402
import test_repro_8115  # noqa: E402
import test_repro_9002  # noqa: E402
from crashpoints import GRAPHS, MODES, in_submission_order, points  # noqa: E402

TESTS = (test_repro_9002.test_repro_9002, test_fixed_9002.test_fixed_9002,
         test_repro_8115.test_repro_8115, test_fixed_8115.test_fixed_8115)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("-n", type=int, default=1000)
    parser.add_argument("--savers", nargs="+", default=["memory"])
    parser.add_argument("--free", action="store_true")
    args = parser.parse_args()
    sys.setswitchinterval(1e-6)
    schedule = contextlib.nullcontext if args.free else in_submission_order
    records = collections.defaultdict(collections.Counter)
    failures = collections.Counter()
    for _ in range(args.n):
        for test in TESTS:
            try:
                test()
            except Exception as e:
                failures[f"{test.__name__}: {type(e).__name__}: {e}"[:300]] += 1
        for saver in args.savers:
            for graph in sorted(GRAPHS):
                for mode in MODES:
                    try:
                        with schedule():
                            found = points(saver, graph, mode)
                    except Exception as e:
                        failures[f"{saver}/{graph}/{mode}: {type(e).__name__}: {e}"[:300]] += 1
                        continue
                    cells = [("baseline", found["baseline"])]
                    cells += [(f"{fault} {c['id']}", c) for fault in ("crash", "fail")
                              for c in found[fault]]
                    for name, cell in cells:
                        records[f"{saver}/{graph}/{mode} {name}"][
                            json.dumps(cell, sort_keys=True)] += 1
    divergent = {key: seen for key, seen in records.items() if len(seen) > 1}
    print(f"{args.n} rounds of {len(TESTS)} tests and {len(records)} recorded runs: "
          f"{sum(failures.values())} failures, {len(divergent)} runs with differing records")
    for message, count in failures.most_common():
        print(f"  failed {count}x: {message}")
    for key, seen in sorted(divergent.items()):
        print(f"  {key}: {len(seen)} different records")
        (first, n1), (second, n2) = seen.most_common(2)
        first, second = json.loads(first), json.loads(second)
        for field in sorted(set(first) | set(second)):
            if first.get(field) != second.get(field):
                print(f"    {field}: {n1}x {first.get(field)} | {n2}x {second.get(field)}")
    return 1 if failures or divergent else 0


if __name__ == "__main__":
    sys.exit(main())
