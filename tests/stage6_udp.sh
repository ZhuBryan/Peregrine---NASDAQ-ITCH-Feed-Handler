#!/usr/bin/env bash
# Stage 6: the network path. Replays a stream over loopback UDP with every 50th packet
# dropped, and requires the output to equal a file replay of the same stream, apart from
# timing lines.
set -euo pipefail
cd "$(dirname "$0")/.."
out=$(mktemp -d)
rx=""
trap '[ -n "$rx" ] && kill "$rx" 2>/dev/null; rm -rf "$out"' EXIT
f=${1:-}
if [ -z "$f" ]; then ./build/stage2 --emit "$out/synth.itch" > /dev/null; f=$out/synth.itch; fi
ip=${2:-127.0.0.1}  # pass a 239.x.x.x address to test multicast
port=31337

./build/itchfh --udp "$ip" "$port" > "$out/udp.txt" &
rx=$!
sleep 0.3
./build/moldsend "$f" "$ip" "$port" --pps 20000 --drop 50
if ! wait "$rx"; then rx=""; echo "FAIL: itchfh --udp exited with an error. Its output:"; cat "$out/udp.txt"; exit 1; fi
rx=""
./build/itchfh "$f" > "$out/file.txt"
timing='wall time|throughput|latency|timer'
if diff <(grep -v -E "$timing" "$out/udp.txt") <(grep -v -E "$timing" "$out/file.txt"); then
  echo "stage 6 passed: output over UDP with 2% loss is identical to the file replay"
else
  echo "FAIL: the UDP output (<) differs from the file replay (>)"; exit 1
fi
