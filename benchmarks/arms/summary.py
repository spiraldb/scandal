"""Summarize medians only within matched host, format and worker groups."""
import csv
from collections import defaultdict
from pathlib import Path
from statistics import geometric_mean
import sys

FIRST = "first engine"
FIELDS = "host format query arm workers wall_ms cpu_ms reads bytes peak_rss_bytes rows_handed_over".split()


def summarize(path):
    with path.open() as source:
        rows = list(csv.DictReader(source))
    groups = defaultdict(list)
    base = {}
    for row in rows:
        key = row["host"], row["format"], row["workers"], row["query"]
        if row["arm"] == FIRST:
            base[key] = row
        groups[(*key[:3], key[3][0], row["arm"])].append(row)

    with path.with_name("totals.csv").open("w") as totals, path.with_name("worst.csv").open("w") as worst:
        total, slow = csv.writer(totals), csv.writer(worst)
        labels = ["host", "format", "workers", "suite", "arm"]
        total.writerow(labels + ["queries", "wall_ms", "cpu_ms", "reads", "bytes",
                                 "max_peak_rss_bytes", "rows_handed_over", "wall_geomean", "cpu_geomean"])
        slow.writerow(labels + ["query", "wall_ratio", "cpu_ratio", "wall_ms"])
        for group, samples in sorted(groups.items()):
            ratios = []
            for row in samples:
                reference = base[(*group[:3], row["query"])]
                wall, cpu = (float(row[k]) / float(reference[k]) for k in ("wall_ms", "cpu_ms"))
                ratios.append((wall, cpu, row["query"], row["wall_ms"]))
            values = []
            for metric in FIELDS[5:]:
                column = [r[metric] for r in samples]
                reduce = max if metric == "peak_rss_bytes" else sum
                parse = float if metric.endswith("_ms") else int
                values.append(reduce(map(parse, column)) if all(column) else "")
            means = [geometric_mean(col) for col in list(zip(*ratios))[:2]]
            total.writerow([*group, len(samples), *values, *means])
            if group[-1] != FIRST:
                for wall, cpu, query, ms in sorted(ratios, reverse=True)[:10]:
                    slow.writerow([*group, query, wall, cpu, ms])


if __name__ == "__main__":
    summarize(Path(sys.argv[1]))
