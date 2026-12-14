"""Validate the physical matrix or delayed split comparison and emit paired summaries."""

import argparse
import csv
import sys
from collections import defaultdict
from itertools import product
from math import ceil
from statistics import median


def summarize(samples, splits):
    runs = defaultdict(dict)
    for sample in samples:
        key = (sample["case"], sample["tier"], int(sample["workers"]), sample["warm"])
        pair = (int(sample["trial"]), sample["reader"])
        if pair in runs[key]:
            raise ValueError(f"Duplicate {key} {pair}")
        if int(sample["rows"]) != 45295 or int(sample["peak_reserved"]) > int(sample["budget"]):
            raise ValueError(f"Invalid {key} {pair}")
        runs[key][pair] = sample

    expected = {
        (case, tier, workers, warm)
        for tier, workers, warm in product(("Resident", "Local", "Delayed"), (1, 2, 4, 8), ("true", "false"))
        for case in (["Default", "Tight"] + (["Target256", "Unbatched", "ZoneCut"] if workers == 4 else []))
    }
    readers = ("Native", "Scandal")
    if splits:
        expected = {key for key in expected if key[0] in ("Default", "Tight") and key[1] == "Delayed"}
        readers += ("Uncapped",)
    if expected != runs.keys():
        raise ValueError(f"Unexpected or missing cases {expected ^ runs.keys()}")
    trials = range(max(trial for group in runs.values() for trial, _ in group) + 1)
    for key, group in runs.items():
        order = []
        for trial in trials:
            index = trial % 3 if splits else 0
            sequence = readers[index:] + readers[:index]
            if trial % 2 == 1:
                sequence = sequence[::-1]
            order.extend((trial, name) for name in sequence)
        if list(group) != order:
            raise ValueError(f"Incomplete or reordered runs for {key}")
        times = {}
        result = dict(zip(("case", "tier", "workers", "warm"), key))
        result["triples" if splits else "pairs"] = len(trials)
        for reader in readers:
            rows = [group[trial, reader] for trial in trials]
            wall = [int(row["wall_ns"]) for row in rows]
            times[reader] = wall
            prefix = reader.lower()
            result[f"{prefix}_first_ms"] = round(median(int(row["first_ns"]) for row in rows) / 1e6, 3)
            result[f"{prefix}_p50_ms"] = round(median(wall) / 1e6, 3)
            result[f"{prefix}_p95_ms"] = round(sorted(wall)[ceil(0.95 * len(wall)) - 1] / 1e6, 3)
            result[f"{prefix}_input_mrows_s"] = round(82311 * 1e3 / median(wall), 3)
            for field in ("batches", "reads", "bytes", "peak_reads", "repeats"):
                result[f"{prefix}_{field}"] = median(int(row[field]) for row in rows)
        controls = ("Native", "Uncapped") if splits else ("Native",)
        for control in controls:
            prefix = f"{control.lower()}_" if splits else ""
            ratios = [s / n for s, n in zip(times["Scandal"], times[control], strict=True)]
            for label, fn in (("min", min), ("median", median), ("max", max)):
                result[f"{prefix}ratio_{label}"] = round(fn(ratios), 3)
        yield result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--native-splits", action="store_true")
    summaries = list(summarize(csv.DictReader(sys.stdin), parser.parse_args().native_splits))
    writer = csv.DictWriter(sys.stdout, summaries[0].keys(), lineterminator="\n")
    writer.writeheader()
    writer.writerows(summaries)
