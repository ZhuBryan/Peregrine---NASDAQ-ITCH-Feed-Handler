#!/usr/bin/env bash
# Wall-clock throughput on a slice of real NASDAQ data, three runs.
#   ./scripts/bench.sh ./build/itchfh     your build
#   ./scripts/bench.sh reference          main's build, checked out into build/reference
# The time includes start-up and loading the file, so it reads lower than the reference's own
# throughput line; compare the two runs of this script with each other.
set -euo pipefail
cd "$(dirname "$0")/.."
bin=${1:?usage: bench.sh <binary | reference>}
if [ "$bin" = reference ]; then
  [ -d build/reference ] || git worktree add --detach build/reference main
  make -s -C build/reference build/itchfh
  bin=build/reference/build/itchfh
fi
f=data/12302019.itch
[ -f "$f" ] || ./scripts/get_data.sh 2000000000 > /dev/null
for run in 1 2 3; do
  start=$(date +%s.%N)
  out=$("$bin" "$f")
  end=$(date +%s.%N)
  n=$(echo "$out" | sed -n 's/^messages *\([0-9]*\).*/\1/p')
  awk -v n="$n" -v s="$start" -v e="$end" -v r="$run" \
    'BEGIN { printf "run %d: %d messages in %.2f s, %.2f M msgs/s wall-clock\n", r, n, e - s, n / (e - s) / 1e6 }'
done
