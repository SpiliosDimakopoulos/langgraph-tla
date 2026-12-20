#!/usr/bin/env bash
# Fetch tla2tools.jar v1.8.0 and pin it by sha256. v1.8.0 is a rolling tag,
# so a different jar later fails loudly instead of quietly changing verdicts.
cd "$(dirname "$0")"
URL=https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar
if ! test -s tla2tools.jar; then
  curl -fsSL -o tla2tools.jar.tmp "$URL" && mv tla2tools.jar.tmp tla2tools.jar || { rm -f tla2tools.jar.tmp; exit 1; }
fi
got=$(sha256sum tla2tools.jar | cut -d' ' -f1)
if test -s tla2tools.sha256; then
  want=$(cat tla2tools.sha256)
  if [ "$got" != "$want" ]; then
    echo "tla2tools.jar sha256 $got does not match pinned $want" >&2
    exit 1
  fi
else
  echo "$got" > tla2tools.sha256
fi
echo "tla2tools.jar ok ($got)"
