#!/usr/bin/env python3
"""Run randomized 30 ms Parquet trials, one checked scan per Linux process."""

import argparse
import csv
import os
import random
import subprocess
import sys
from pathlib import Path


def matrix(diagnostic):
    for target in ("default", "256"):
        for workers in (1, 2, 4, 8):
            for case in ("Misaligned", "Wide"):
                for variant in ("Base", "Tight", "Cold"):
                    yield case, target, workers, variant
                if case == "Misaligned":
                    yield case, target, workers, "Chunk"
                if workers == 4 and not diagnostic:
                    yield case, target, workers, "Repeat"
        for case in ("AlignedA", "Aligned", "Dictionary", "Satisfied"):
            yield case, target, 4, "Base"
    for target in ("1024", "4096"):
        yield "Misaligned", target, 4, "Base"


def available_kib():
    for line in Path("/proc/meminfo").read_text().splitlines():
        if line.startswith("MemAvailable:"):
            return int(line.split()[1])
    raise RuntimeError("MemAvailable missing")


def timeline(output):
    """Summarize one diagnostic scan through the first materialized row."""
    records = list(csv.reader(output.splitlines()))
    reads = [r for r in records if r[:1] == ["transfer"]]
    parks = [r for r in records if r[:1] == ["park"]]
    first = min(int(r[-1]) for r in records if r[:1] == ["first"])
    row_index = next(i for i, r in enumerate(reads) if r[5] == "row")
    row = reads[row_index]
    parked = sum(max(0, min(first, int(r[-1])) - int(r[-2])) for r in parks)
    pending = sum(max(0, min(first, int(r[-1])) - int(r[-2])) for r in reads)
    return dict(reads=len(reads), preceding_reads=row_index,
                preceding_a=sum(r[5] == "a" for r in reads[:row_index]),
                preceding_b=sum(r[5] == "b" for r in reads[:row_index]),
                row_issued_ns=row[-2], row_complete_ns=row[-1],
                output_ns=first, parked_before_output_ns=parked, pending_before_output_ns=pending)


def sample(binary, diagnostic, case, target, workers, variant, trace=False):
    free = available_kib()
    if free < 1024 * 1024:
        raise RuntimeError(f"Only {free} KiB of available memory")
    mode = "Base" if variant == "Repeat" else variant
    env = dict(os.environ, SCANDAL_CASES=case, SCANDAL_TARGETS=target,
               SCANDAL_WORKERS=str(workers), SCANDAL_VARIANTS=mode, SCANDAL_DELAY_MS="30")
    if trace:
        env["SCANDAL_TIMELINE"] = "1"
    command = ["/usr/bin/time", "-f", "rss=%M", binary, "--ignored", "--exact",
               "delayed::delayed_predicate_work", "--nocapture"]
    result = subprocess.run(command, env=env, capture_output=True, text=True, timeout=135)
    if result.returncode:
        raise RuntimeError(f"{case} {target} {workers} {variant}\n{result.stdout}\n{result.stderr}")

    def rows(prefix):
        return [line.split(prefix, 1)[1].split(",")
                for line in result.stdout.splitlines() if prefix in line]

    if bool(rows("decoded,")) != diagnostic:
        raise RuntimeError("Select the matching timing or page-trace binary")
    fields, values = rows("decoded," if diagnostic else "delayed,")
    if values[:4] != [case, target, str(workers), mode]:
        raise RuntimeError(f"Wrong scan selected: {values}")
    values[3] = variant
    record = dict(zip(fields, values, strict=True))
    if trace:
        record.update(timeline(result.stdout))
    if not diagnostic:
        rss, = [int(line[4:]) for line in result.stderr.splitlines() if line.startswith("rss=")]
        record.update(rss_kib=rss, available_kib=free)
    return record


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--diagnostic", action="store_true")
    parser.add_argument("--timeline", action="store_true", help="Trace Wide startup with page-trace")
    parser.add_argument("--trials", type=int)
    args = parser.parse_args()
    diagnostic = args.diagnostic or args.timeline
    rng = random.Random(176)
    writer = None
    for trial in range(1, 1 + (args.trials or (1 if args.diagnostic else 10))):
        cells = [("Wide", "256", 8, "Base")] if args.timeline else list(matrix(diagnostic))
        rng.shuffle(cells)
        for order, cell in enumerate(cells):
            record = dict(trial=trial, order=order,
                          **sample(args.binary.resolve(), diagnostic, *cell, trace=args.timeline))
            if writer is None:
                writer = csv.DictWriter(sys.stdout, record.keys(), lineterminator="\n")
                writer.writeheader()
            writer.writerow(record)
            sys.stdout.flush()


if __name__ == "__main__":
    main()
