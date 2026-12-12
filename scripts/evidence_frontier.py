"""Re-execute worker_matrix, then compare like-for-like physical work and CPU.

Pass the optimized worker_matrix test executable. stdout is long-form CSV.
Aggregate scores and uniform distributions over adversarial cases are avoided.
"""

import argparse
import csv
import io
import os
import random
import resource
import statistics
import subprocess
import sys
from collections import defaultdict

# The I/O projection uses the same dimensions as the CPU comparison minus CPU.
# Require the alternative to drain no later, even for an early result.
AXES = ("done_ns", "first_ns", "drain_ns", "bytes", "gets", "peak_io_bytes")
POLICIES = ("adaptive", "read", "wait")


def replay(binary, key=None, repeat=1):
    env = {k: v for k, v in os.environ.items() if not k.startswith("SCANDAL_FRONTIER_")}
    if key:
        env["SCANDAL_FRONTIER_CASE"] = ",".join(key)
        env["SCANDAL_FRONTIER_REPEAT"] = str(repeat)
    before = resource.getrusage(resource.RUSAGE_CHILDREN)
    output = subprocess.check_output(
        [binary, "--exact", "evidence::frontier::replay_csv", "--ignored", "--nocapture"],
        env=env, text=True,
    )
    after = resource.getrusage(resource.RUSAGE_CHILDREN)
    cpu = (after.ru_utime - before.ru_utime) + (after.ru_stime - before.ru_stime)
    rows = csv.DictReader(line for line in io.StringIO(output)
                          if line.startswith(("host,", "fixed,", "tokio,")))
    return list(rows), cpu * 1e6 / repeat


def measure(binary, repeat, blocks):
    matrix, _ = replay(binary)
    if not matrix:
        raise RuntimeError("missing replay output")
    keys = list(matrix[0])[:6]
    groups = defaultdict(dict)
    for row in matrix:
        case = tuple(row[k] for k in keys)
        policy = row["policy"]
        if policy in groups[case]:
            raise ValueError(f"duplicate {case} {policy}")
        groups[case][policy] = row

    # Matched blocks with fresh processes and a fixed shuffle seed. Use a
    # subset for CPU measurements. Every selected case includes both outcomes.
    samples = defaultdict(list)
    rng = random.Random(9721)
    selected = [case for case in groups
                if case[:4] in (("fixed", "simple", "4097", "2"),
                                ("tokio", "million", "4097", "2"))
                and case[4] in ("late", "slow", "gated", "warm")]
    if blocks and not selected:
        raise ValueError("missing CPU cases")
    for block in range(blocks):
        rng.shuffle(selected)
        for case in selected:
            order = list(POLICIES)
            rng.shuffle(order)
            for policy in order:
                key = (*case, policy)
                rows, cpu = replay(binary, key, repeat)
                if rows != [groups[case][policy]]:
                    raise ValueError(f"replay diverged for {key}")
                samples[key].append(cpu)

    writer = csv.DictWriter(sys.stdout, fieldnames=[*matrix[0], "cpu_us", "samples_us",
                                                    "frontier", "speedup_vs_auto", "cpu_wins"])
    writer.writeheader()
    for case, variants in groups.items():
        if set(variants) != set(POLICIES):
            raise ValueError(f"incomplete group {case}")
        times = {p: samples.get((*case, p), []) for p in POLICIES}
        points = {p: [int(row[a]) for a in AXES] +
                  ([statistics.median(times[p])] if times[p] else [])
                  for p, row in variants.items()}

        def dominates(p, q):
            return points[p] != points[q] and all(
                a <= b for a, b in zip(points[p], points[q], strict=True))

        for p, row in variants.items():
            speedup = ""
            if dominates(p, "adaptive"):
                speedup = int(variants["adaptive"]["done_ns"]) / int(row["done_ns"])
            writer.writerow(dict(
                row, cpu_us=statistics.median(times[p]) if times[p] else "",
                samples_us=" ".join(f"{x:.4f}" for x in times[p]),
                frontier=int(not any(dominates(q, p) for q in variants)),
                speedup_vs_auto=speedup,
                cpu_wins=sum(x < y for x, y in zip(times[p], times["adaptive"], strict=True))
                if times[p] else "",
            ))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary")
    parser.add_argument("--repeat", type=int, default=3000)
    parser.add_argument("--blocks", type=int, default=9, help="zero runs only the I/O projection")
    args = parser.parse_args()
    if args.blocks < 0 or args.repeat < 1:
        parser.error("expected nonnegative blocks and a positive repeat count")
    measure(args.binary, args.repeat, args.blocks)
