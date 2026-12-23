#!/usr/bin/env bash
# Usage: tools/run_tlc.sh <cfg> <out>
# Runs TLC on the spec a cfg belongs to (the race cfgs, 8115*, use
# PutWritesRace.tla; the rest LangGraphCheckpoint.tla) and records a scrubbed
# copy of the output. Exit codes of TLC: 0 no error, 12 safety violation,
# 13 liveness violation (both recorded, this script exits 0); anything else
# is a broken run and this script exits 1. A run past 1e6 distinct states or
# 300 s is stopped: such a model belongs on a bigger machine.
cfg=$1; out=$2
set -o pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root" || exit 1
test "$cfg" -ef "spec/$(basename "$cfg")" || { echo "$cfg is not a cfg in spec/" >&2; exit 1; }
PY=python
for venv in .venv/bin/python .venv/Scripts/python; do
  if test -x "$venv"; then PY=$venv; fi
done
case "$(basename "$cfg")" in
  8115*) spec=spec/PutWritesRace.tla ;;
  *) spec=spec/LangGraphCheckpoint.tla ;;
esac
bash tools/get_tla.sh >/dev/null || exit 1
mkdir -p states
raw=$(mktemp)
# TLC wants to be run from the spec's folder with a bare module name.
(cd spec && exec java -XX:+UseParallelGC -cp ../tools/tla2tools.jar tlc2.TLC -workers 1 -noGenerateSpecTE \
  -metadir "../states/$(basename "$cfg" .cfg)" -config "$(basename "$cfg")" "$(basename "$spec" .tla)") > "$raw" 2>&1 &
PID=$!
start=$(date +%s); stopped=""
while kill -0 "$PID" 2>/dev/null; do
  sleep 1
  n=$(grep -oE "Progress\([0-9]+\) at .*: [0-9,]+ states generated .* [0-9,]+ distinct states found" "$raw" \
      | tail -1 | sed -E 's/.* ([0-9,]+) distinct states found/\1/' | tr -d ',')
  if [ -n "$n" ] && [ "$n" -gt 1000000 ] || [ $(( $(date +%s) - start )) -gt 300 ]; then
    kill "$PID"; stopped="stopped: too large for this runner"; break
  fi
done
wait "$PID"; rc=$?
{ cat "$raw" || exit 1; [ -n "$stopped" ] && echo "$stopped"; echo "tlc exit code: $rc"; } | "$PY" tools/scrub.py > "$out" \
  || { echo "could not record $out" >&2; rm -f "$raw"; exit 1; }
rm -f "$raw"
[ -n "$stopped" ] && exit 1
case $rc in 0|12|13) exit 0 ;; *) exit 1 ;; esac
