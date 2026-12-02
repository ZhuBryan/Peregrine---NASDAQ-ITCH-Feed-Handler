#!/usr/bin/env bash
# Stage 4: the feed handler end to end. Checks the contract at the top of src/main.cpp on a
# synthetic stream, read from a file and from stdin, and on real data if you have downloaded it.
set -euo pipefail
cd "$(dirname "$0")/.."
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
./build/stage2 --emit "$out/synth.itch" > /dev/null

check() {  # label, expected message count, command...
  local label=$1 expected=$2
  shift 2
  if ! "$@" > "$out/run.txt"; then
    echo "FAIL ($label): itchfh exited with an error. Its output:"; cat "$out/run.txt"; exit 1
  fi
  if ! grep -Eq "^messages +$expected([^0-9]|$)" "$out/run.txt"; then
    echo "FAIL ($label): expected a line starting 'messages $expected'. Its output:"; cat "$out/run.txt"; exit 1
  fi
  if ! grep -q " 0 unknown order refs" "$out/run.txt"; then
    echo "FAIL ($label): expected ' 0 unknown order refs'. Its output:"; cat "$out/run.txt"; exit 1
  fi
  if ! grep -q "matches books" "$out/run.txt"; then
    echo "FAIL ($label): expected 'matches books'. Its output:"; cat "$out/run.txt"; exit 1
  fi
  echo "ok: $label"
}

n=$(python3 tests/count_messages.py "$out/synth.itch")
check "synthetic stream, file" "$n" ./build/itchfh "$out/synth.itch"
check "synthetic stream, stdin" "$n" sh -c "./build/itchfh - < '$out/synth.itch'"
if [ -f data/12302019.itch ]; then
  check "real data (data/12302019.itch)" '[0-9]+' ./build/itchfh data/12302019.itch
else
  echo "skipped real data: run ./scripts/get_data.sh 300000000 to add a 300 MB slice"
fi
echo "stage 4 passed"
