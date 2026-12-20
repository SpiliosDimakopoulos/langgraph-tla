"""Summarise out/divergences.jsonl, or replay one signature.

  python tools/fuzz_replay.py                 table: signature, hits, feature sets, smallest case
  python tools/fuzz_replay.py SIG [runs]      rerun the smallest case of SIG `runs` times (default 20)
  python tools/fuzz_replay.py SIG show        print per-variant observations of that case
"""
import json
import pathlib
import pprint
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
from fuzz.gen import Case, Node, Spec  # noqa: E402,F401
from fuzz.proxy import Fault  # noqa: E402,F401
from fuzz.run import VARIANTS, run_variant, stable  # noqa: E402

rows = [
    json.loads(line)
    for f in sorted((pathlib.Path(__file__).resolve().parent.parent / "out").glob("*divergences.jsonl"))
    for line in f.open()
]
by = {}
for r in rows:
    by.setdefault(r["sig"], []).append(r)
if len(sys.argv) == 1:
    for sig in sorted(by):
        rs = by[sig]
        small = min(rs, key=lambda r: len(r["case"]))
        print(f"{sig}  hits={len(rs)}  feats={sorted({r['feat'] for r in rs})}\n    {small['case']}\n    {small['detail'][:300]}")
else:
    sig = sys.argv[1]
    small = min(by[sig], key=lambda r: len(r["case"]))
    case = eval(small["case"])
    print(case)
    if len(sys.argv) > 2 and sys.argv[2] == "show":
        for v in ("base",) + VARIANTS:
            o = run_variant(case, "mem/sync", fault=False) if v == "base" else run_variant(case, v)
            print("==", v)
            pprint.pprint(o, width=150)
    else:
        runs = int(sys.argv[2]) if len(sys.argv) > 2 else 20
        print(f"{stable(case, sig, runs)}/{runs}")
