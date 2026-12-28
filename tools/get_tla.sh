#!/usr/bin/env bash
# Fetch tla2tools.jar v1.7.4 and check its sha256, so a different jar fails
# loudly instead of quietly changing verdicts. Not v1.8.0: that tag is rolling,
# its jar is rebuilt in place and every rebuild would break the pin.
cd "$(dirname "$0")"
URL=https://github.com/tlaplus/tlaplus/releases/download/v1.7.4/tla2tools.jar
if ! test -s tla2tools.jar; then
  curl -fsSL -o tla2tools.jar.tmp "$URL" && mv tla2tools.jar.tmp tla2tools.jar || { rm -f tla2tools.jar.tmp; exit 1; }
fi
got=$(sha256sum tla2tools.jar | cut -d' ' -f1)
want=$(cat tla2tools.sha256) && test -n "$want" || { echo "tla2tools.sha256 is missing or empty" >&2; exit 1; }
if [ "$got" != "$want" ]; then
  echo "tla2tools.jar sha256 $got does not match pinned $want" >&2
  exit 1
fi
echo "tla2tools.jar ok ($got)"
