"""Run the crash-consistency checks on every saver recovery/savers.py registers.

    python tools/run_recovery.py            # built-in savers, plus any the environment names
    python tools/run_recovery.py --only Redis

Writes results/recovery/<saver>.json and prints one report per saver. Failures
are findings about the saver, so the exit code is 0 unless a check itself broke.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from recovery import validate_recovery  # noqa: E402
from recovery.savers import registered  # noqa: E402

OUT = ROOT / "results" / "recovery"


async def main(only: str | None) -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    for reg, sync in registered():
        if only and only.lower() not in reg.name.lower():
            continue
        report = await validate_recovery(reg, sync=sync)
        report.print_report()
        name = re.sub(r"[^A-Za-z0-9]+", "_", report.checkpointer_name).strip("_")
        text = json.dumps(report.to_dict(), indent=1, sort_keys=True) + "\n"
        (OUT / f"{name}.json").write_text(text, encoding="utf-8", newline="\n")
    return 0


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", help="run the savers whose name contains this")
    sys.exit(asyncio.run(main(ap.parse_args().only)))
