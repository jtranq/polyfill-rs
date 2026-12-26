#!/usr/bin/env bash
# Write raw timings to stdout, and a pooled summary to stderr.
set -euo pipefail
cd "$(dirname "$0")/.."
export NO_PROXY=127.0.0.1,localhost
export no_proxy="$NO_PROXY"
export CARGO_PROFILE_RELEASE_LTO=thin
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
samples="$work/samples.csv"
build_example() {
    cargo build --release --locked --example order_latency --features "$2" --message-format=json |
        python3 -c '
import json, sys, shutil
for line in sys.stdin:
    msg = json.loads(line)
    if msg.get("reason") == "compiler-message":
        print(msg["message"]["rendered"], file=sys.stderr)
    if msg.get("executable") and msg["target"]["name"] == "order_latency":
        shutil.copy(msg["executable"], sys.argv[1])
' "$work/$1"
}
features=official-client-benchmark
if [[ ${1:-} == --direct ]]; then
    features+=,direct-orders
fi
build_example portable "$features"
build_example native "$features,native-signing"
for run in portable native native portable portable native
do
    "$work/$run" "$@" >> "$samples"
done
cat "$samples"
python3 - "$samples" >&2 <<'PY'
import collections
import csv
import math
import statistics
import sys

samples = collections.defaultdict(list)
with open(sys.argv[1]) as f:
    for signer, step, _, client, ns in csv.reader(f):
        samples[signer, step, client].append(int(ns) / 1000)
print("signer step client samples p50_us p95_us p99_us")
for key, values in sorted(samples.items()):
    values.sort()
    p95, p99 = (values[math.ceil(q * len(values)) - 1] for q in (0.95, 0.99))
    print(*key, len(values), f"{statistics.median(values):.2f} {p95:.2f} {p99:.2f}")
PY
