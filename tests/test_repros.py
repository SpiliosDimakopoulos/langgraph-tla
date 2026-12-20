"""Saver defects as standalone scripts: each runs when its service is named in the
environment (the CI job savers) and must print what the .txt next to it holds."""
import os
import pathlib
import subprocess
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parent.parent
REPROS = {
    "dynamodb_partial_put_writes": "DYNAMODB_ENDPOINT",
    "valkey_resent_put_listed_twice": "VALKEY_URL",
    "redis_pydantic_state_returned_as_dict": "REDIS_URL",
}


def test_every_script_listed():
    assert {p.stem for p in (ROOT / "recovery" / "repros").glob("*.py")} == set(REPROS)


@pytest.mark.parametrize("name", REPROS)
def test_repro(name):
    if not os.environ.get(REPROS[name]):
        if os.environ.get("REPROS_REQUIRED"):  # the savers job: a skip there is a failure
            pytest.fail(f"{REPROS[name]} not set")
        pytest.skip(f"{REPROS[name]} not set")
    script = ROOT / "recovery" / "repros" / f"{name}.py"
    out = subprocess.run([sys.executable, str(script)], capture_output=True, text=True,
                         timeout=300, cwd=ROOT)
    assert out.returncode == 0, out.stderr
    assert out.stdout == script.with_suffix(".txt").read_text(encoding="utf-8")
