"""Compare two Linux executables in randomized ABBA/BAAB blocks.

Example (supply the corresponding commit IDs and build details for real runs)

  python3 scripts/paired.py --base ./old --candidate ./new --output run-1 \
    --prefix wave --keys columns,mode,waves,issued --metric total_ns \
    -- --ignored --exact subscription_lifetimes --nocapture

Keep secrets out of command arguments, build metadata and harness output.
Only explicit environment overrides are logged, with most values redacted.
"""

import argparse
import csv
import hashlib
import json
import math
import os
import platform
import random
import subprocess
import time
from collections import defaultdict
from pathlib import Path
from statistics import median


def arguments():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    for side in ("base", "candidate"):
        parser.add_argument("--" + side, type=Path, required=True)
        parser.add_argument("--" + side + "-ref")
    parser.add_argument("--build-info", help="shared compiler version, flags, features and fixture hashes")
    parser.add_argument("--output", type=Path, required=True, help="new directory")
    parser.add_argument("--blocks", type=int, default=6)
    parser.add_argument("--warmups", type=int, default=2, help="processes per executable")
    parser.add_argument("--seed", type=int, default=9721)
    parser.add_argument("--env", action="append", default=[], metavar="NAME=VALUE")
    parser.add_argument("--prefix", help="first CSV field shared by header and data on stdout")
    parser.add_argument("--keys", help="comma-separated case columns, excluding repetition number")
    parser.add_argument("--metric", default="ns")
    parser.add_argument("args", nargs=argparse.REMAINDER)
    opts = parser.parse_args()
    if opts.args[:1] == ["--"]:
        opts.args.pop(0)
    if opts.blocks < 1 or opts.warmups < 0:
        parser.error("need positive blocks and nonnegative warmups")
    if bool(opts.prefix) != bool(opts.keys):
        parser.error("use --prefix and --keys together")
    opts.keys = [key.strip() for key in opts.keys.split(",")] if opts.keys else []
    if "" in opts.keys or len(set(opts.keys + [opts.metric])) != len(opts.keys) + 1:
        parser.error("key and metric names must be distinct and nonempty")
    if any("=" not in item or item.startswith("=") for item in opts.env):
        parser.error("expected --env NAME=VALUE")
    opts.env = dict(item.split("=", 1) for item in opts.env)
    return opts


def binary(path, ref, args):
    path = path.resolve(strict=True)
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return dict(argv=[str(path), *args], source_ref=ref, sha256=digest.hexdigest())


def measure(argv, env, stem):
    with stem.with_suffix(".stdout").open("wb") as out, stem.with_suffix(".stderr").open("wb") as err:
        start = time.perf_counter_ns()
        with subprocess.Popen(argv, env=env, stdout=out, stderr=err) as proc:
            # Reap this child directly so peak RSS is per process, not cumulative.
            _, status, usage = os.wait4(proc.pid, 0)
            wall = time.perf_counter_ns() - start
            proc.returncode = os.waitstatus_to_exitcode(status)
    return dict(exit_code=proc.returncode, wall_ns=wall,
                cpu_ns=round((usage.ru_utime + usage.ru_stime) * 1e9),
                peak_rss_kib=usage.ru_maxrss)


def cases(path, opts):
    if not opts.prefix:
        return {}
    groups = defaultdict(list)
    with path.open(newline="") as stream:
        rows = csv.reader((line for line in stream if line.startswith(opts.prefix + ",")), strict=True)
        header = next(rows, [])
        if len(set(header)) != len(header) or not set(opts.keys + [opts.metric]) <= set(header):
            raise ValueError(f"{path} missing or ambiguous CSV header")
        for fields in rows:
            row = dict(zip(header, fields, strict=True))
            key = tuple(row[k] for k in opts.keys)
            value = float(row[opts.metric])
            if "" in key or not math.isfinite(value) or value < 0:
                raise ValueError(f"{path} invalid case or measurement")
            groups[key].append(value)
    if not groups:
        raise ValueError(f"{path} missing CSV data")
    return groups


def interval(deltas):
    # Invert the two-sided sign test for the population median. With six
    # independent blocks the full observed range has 96.875% coverage.
    n = len(deltas)
    tail = 0
    for k in range(n // 2 + 1):
        tail += math.comb(n, k)
        if 40 * tail > 2**n:
            if k == 0:
                return None, None
            ordered = sorted(deltas)
            return ordered[k - 1], ordered[-k]


def mad(values):
    center = median(values)
    return median(abs(value - center) for value in values)


def summarize(path, samples, opts):
    with path.open("w", newline="") as out:
        writer = csv.writer(out)
        writer.writerow(["scope", *opts.keys, "metric", "base_median", "base_mad",
                         "candidate_median", "candidate_mad", "paired_delta_median",
                         "paired_delta_mad", "ci95_low", "ci95_high"])
        for (key, metric), blocks in samples.items():
            base, candidate, deltas = [], [], []
            for block in blocks.values():
                base.extend(block["A"])
                candidate.extend(block["B"])
                deltas.append(median(block["B"]) - median(block["A"]))
            writer.writerow(["case" if key else "process", *(key or [""] * len(opts.keys)),
                             metric, median(base), mad(base), median(candidate), mad(candidate),
                             median(deltas), mad(deltas), *interval(deltas)])


def main():
    opts = arguments()
    binaries = {"A": binary(opts.base, opts.base_ref, opts.args),
                "B": binary(opts.candidate, opts.candidate_ref, opts.args)}
    rng = random.Random(opts.seed)
    warmups = [rng.choice(("AB", "BA")) for _ in range(opts.warmups)]
    blocks = [rng.choice(("ABBA", "BAAB")) for _ in range(opts.blocks)]
    public = {"RAYON_NUM_THREADS", "TOKIO_WORKER_THREADS", "RUST_TEST_THREADS", "SCANDAL_ROUNDS"}
    overrides = {k: v if k in public and v.isdecimal() else "<redacted>" for k, v in opts.env.items()}
    manifest = dict(binaries=binaries, build_info=opts.build_info, cwd=os.getcwd(),
                    host=platform.platform(), env_overrides=overrides, seed=opts.seed,
                    warmups=warmups, blocks=blocks, prefix=opts.prefix, keys=opts.keys,
                    metric=opts.metric, delta="candidate minus base within each block",
                    ci95="distribution-free median interval, blank below six independent blocks")
    opts.output.mkdir(parents=True, mode=0o700)
    (opts.output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    samples = defaultdict(lambda: defaultdict(lambda: defaultdict(list)))
    expected = None
    with (opts.output / "samples.jsonl").open("w") as log:
        for index, order in enumerate(warmups + blocks, start=1 - len(warmups)):
            for position, side in enumerate(order, start=1):
                stem = opts.output / f"{index:04d}-{position}-{side}"
                result = measure(binaries[side]["argv"], os.environ | opts.env, stem)
                record = dict(stem=stem.name, warmup=index <= 0, block=index, side=side, **result)
                print(json.dumps(record), file=log, flush=True)
                if result["exit_code"]:
                    raise SystemExit(f"{stem} failed, see raw output")
                groups = cases(stem.with_suffix(".stdout"), opts)
                counts = {key: len(values) for key, values in groups.items()}
                if expected is not None and counts != expected:
                    raise SystemExit(f"{stem} case keys or repetition counts changed")
                expected = counts
                if index > 0:
                    for metric in ("wall_ns", "cpu_ns", "peak_rss_kib"):
                        samples[(), metric][index][side].append(result[metric])
                    for key, values in groups.items():
                        samples[key, opts.metric][index][side].append(median(values))
    summarize(opts.output / "summary.csv", samples, opts)


if __name__ == "__main__":
    main()
