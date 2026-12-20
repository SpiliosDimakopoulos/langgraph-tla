"""Differential fuzzing: generated graphs, one saver fault, four ways of running them.

The findings scripts in fuzz/findings/ must print what their .txt holds. The
differential property runs a few examples per feature set and collects to
out/divergences.jsonl; set FUZZ_N for a real run.

FUZZ_N        examples per feature set (default 3, max 300)
FUZZ_FEATS    comma list of feature sets to run (default: all)
FUZZ_SIG      fail (and let Hypothesis shrink) only on signatures starting with this
              prefix; unset = collect to out/divergences.jsonl and never fail
FUZZ_VARIANTS comma list, default all four
"""
import json
import os
import pathlib
import subprocess
import sys

import pytest
from hypothesis import HealthCheck, Phase, given, seed, settings

from fuzz.gen import OPTIONAL, cases
from fuzz.run import VARIANTS, check, stable

ROOT = pathlib.Path(__file__).resolve().parent.parent
OUT = ROOT / "out" / "divergences.jsonl"
N = min(int(os.environ.get("FUZZ_N", "3")), 300)
SIG = os.environ.get("FUZZ_SIG")
VARS = tuple(os.environ.get("FUZZ_VARIANTS", ",".join(VARIANTS)).split(","))
SETS = ["base"] + list(OPTIONAL) + ["all"]
if os.environ.get("FUZZ_FEATS"):
    SETS = os.environ["FUZZ_FEATS"].split(",")
FINDINGS = sorted((ROOT / "fuzz" / "findings").glob("*.py"))
_types = {}


@pytest.mark.parametrize("script", FINDINGS, ids=lambda p: p.stem[:2])
def test_finding_reproduces(script):
    out = subprocess.run([sys.executable, str(script)], capture_output=True, text=True,
                         timeout=120, cwd=ROOT)
    assert out.returncode == 0, out.stderr
    assert out.stdout + out.stderr == script.with_suffix(".txt").read_text(encoding="utf-8")


def test_findings_present():
    assert len(FINDINGS) == 5


def _exc(sig):
    # one exception type per signature, so Hypothesis shrinks each separately
    return _types.setdefault(sig, type("Divergence_" + sig.replace("|", "_").replace(":", "_"), (AssertionError,), {}))


def _feats(name):
    if name == "base":
        return frozenset()
    if name == "all":
        return frozenset(OPTIONAL)
    return frozenset(name.split("+"))


@pytest.mark.parametrize("name", SETS)
def test_differential(name):
    counter = {"n": 0}
    OUT.parent.mkdir(exist_ok=True)

    @seed(20261220)
    @settings(
        max_examples=N,
        deadline=None,
        database=None,  # @seed makes each run the same; a database would only replay it
        suppress_health_check=list(HealthCheck),
        phases=[Phase.explicit, Phase.generate, Phase.shrink],
    )
    @given(case=cases(_feats(name)))
    def prop(case):
        counter["n"] += 1
        divs = check(case, VARS)
        if SIG is None:
            with OUT.open("a") as f:
                for sig, detail in divs.items():
                    f.write(json.dumps({"feat": name, "sig": sig, "case": repr(case), "detail": repr(detail)[:600]}) + "\n")
            return
        for sig in sorted(divs):
            if sig.startswith(SIG) and stable(case, sig, 4) == 4:
                raise _exc(sig)(f"{case!r}\n{divs[sig]!r}")

    prop.__name__ = prop.__qualname__ = f"prop_{name}"
    try:
        prop()
    finally:
        with (ROOT / "out" / "examples_run.txt").open("a") as f:
            f.write(f"{name} {counter['n']} sig={SIG}\n")
