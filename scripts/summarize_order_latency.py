"""Read benchmark_orders.sh --direct samples and report the README comparison."""

import csv
import itertools
import math
import statistics
import sys
from collections import defaultdict


def percentiles(values):
    values.sort()
    return (statistics.median(values), values[math.ceil(0.99 * len(values)) - 1])


samples = defaultdict(list)
for signer, case, _, client, ns in csv.reader(sys.stdin):
    samples[signer, case, client].append(int(ns))

rows = []
summary = {}
rounds = set()
for stage in ("build", "signed-to-wire", "loopback", "ack"):
    reductions = []
    for signer, exchange, path in itertools.product(
        ("native", "portable"), ("v2", "v3"), ("cached", "prepared")
    ):
        case = f"direct-{exchange}-{path}-{stage}"
        ours = samples.pop((signer, case, "polyfill"), [])
        sdk = samples.pop((signer, case, "official"), [])
        n, remainder = divmod(len(ours), 4000 if stage == "build" else 1200)
        if len(ours) != len(sdk) or not n or remainder:
            sys.exit(f"Incomplete samples for {signer} {case}")
        rounds.add(n)
        pairs = list(zip(percentiles(ours), percentiles(sdk)))
        # Compare like percentiles within each configuration before aggregating.
        reductions.append([100 * (1 - a / b) for a, b in pairs])
        timings = [ns / 1000 for pair in pairs for ns in pair]
        rows.append([signer, exchange, path, stage, len(ours), *timings])
    summary[stage] = tuple(map(statistics.median, zip(*reductions)))

if samples or len(rounds) != 1:
    sys.exit("Expected the same number of complete --direct rounds for every case")
print(f"Latency reduction vs SDK over {rounds.pop()} rounds", file=sys.stderr)
for stage, (p50, p99) in summary.items():
    print(f"{stage}  p50 {p50:.1f}%  p99 {p99:.1f}%", file=sys.stderr)

writer = csv.writer(sys.stdout, lineterminator="\n")
writer.writerow(
    [
        "signer",
        "exchange",
        "path",
        "stage",
        "samples_per_client",
        "polyfill_p50_us",
        "sdk_p50_us",
        "polyfill_p99_us",
        "sdk_p99_us",
    ]
)
writer.writerows(rows)
