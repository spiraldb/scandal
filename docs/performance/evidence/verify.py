"""Recompute the published physical controls and paired medians from raw CSV.

Use order.py for the separately trained ordering references. Never interpret
a timing threshold as a CI assertion or as permission to enable a new policy.
"""

import csv
from collections import defaultdict
from pathlib import Path
from statistics import median

ROOT = Path(__file__).parent


def rows(name):
    with (ROOT / f"{name}.csv").open(newline="") as stream:
        yield from csv.DictReader(stream)


def matched(name, dimensions, samples, arms, expected, arm="build"):
    """Require exactly one observation per build within each matched trial."""
    groups = defaultdict(lambda: defaultdict(dict))
    for row in rows(name):
        key = tuple(row[col] for col in dimensions)
        sample = tuple(row[col] for col in samples)
        trial = groups[key][sample]
        if row[arm] in trial:
            raise ValueError((name, key, sample, "duplicate", row[arm]))
        trial[row[arm]] = row
    if not groups:
        raise ValueError((name, "empty input"))
    for key, trials in groups.items():
        if len(trials) != expected or any(set(t) != set(arms) for t in trials.values()):
            raise ValueError((name, key, "incomplete pairs"))
        yield key, [[t[a] for a in arms] for t in trials.values()]


def delta(pairs, metric):
    return median(100 * (int(b[metric]) / int(a[metric]) - 1) for a, b, *_ in pairs)


def fixed():
    domains = defaultdict(list)
    for row in rows("fixed"):
        if (row["policy"] == "Adaptive" and row["stats"] == "true"
                and row["project_a"] == "false" and row["delay_ms"] == "30"
                and row["case"] != "Positive"):
            domains[row["trial"], row["domain"]].append(row)
    assert len(domains) == 40
    for trial in {key[0] for key in domains}:
        samples = [pair for (t, _), pair in domains.items() if t == trial]
        assert len(samples) == 8
        assert all(sorted(r["first"] for r in pair) == ["A", "B"] for pair in samples)
        fixed_bytes = min(sum(int(r["bytes"]) for pair in samples for r in pair
                              if r["first"] == order) for order in ("A", "B"))
        best = sum(min(int(r["bytes"]) for r in pair) for pair in samples)
        assert (fixed_bytes, best) == (2032340, 1901180)


def scaling():
    controls = dict(matched("scaling-controls", ["case", "rtt_ns"], ["trial"],
                            ["parent", "candidate", "repeat"], 12))
    assert len(controls) == 18
    for pairs in controls.values():
        for trial in pairs:
            for k in ("rows", "batches", "reads", "bytes", "rounds", "distinct_pages",
                      "data_page_hits", "peak_reserved_bytes", "sampled_segment_bytes"):
                assert len({r[k] for r in trial}) == 1, (trial, k)
    for metric in ("wall_ns", "first_ns"):
        worst = max((delta(pairs, metric), k) for k, pairs in controls.items())
        print("Largest control change", metric, worst[1], f"{worst[0]:+.2f}%")
    for (layout, count), pairs in matched("scaling-cpu", ["inputs", "predicates"],
                                          ["run"], ["cpuParent", "cpuFinal"], 10):
        assert all(a["scans"] == b["scans"] for a, b in pairs)
        print("CPU", layout, count, f"{delta(pairs, 'cpu_ns'):+.2f}%")


def dictionary(name, build):
    groups = dict(matched(name, ["encoding", "case", "cardinality"],
                          ["run", "trial"], ["dict-parent-final", build], 56))
    assert len(groups) == 28
    for key, pairs in groups.items():
        for parent, candidate in pairs:
            for k in ("output", "scans", "values", "proven"):
                assert parent[k] == candidate[k], (key, k)
            if key[:2] == ("Dict", "All"):
                assert (parent["codes"], candidate["codes"]) == ("28672", "0")
            else:
                assert parent["codes"] == candidate["codes"]
        print(name, "wall", *key, f"{delta(pairs, 'wall_ns'):+.2f}%")


def taxi():
    arms = ["df-parquet", "scandal-df-parquet+opt", "vortex-datafusion-v1", "scandal-df-vortex+opt"]
    groups = dict(matched("taxi", ["backend", "workload"], ["round"], arms, 4, "engine"))
    assert len(groups) == 6
    answers = defaultdict(set)
    for key, trials in sorted(groups.items()):
        for trial in trials:
            assert sorted(r["position"] for r in trial) == ["1", "2", "3", "4"]
            for r in trial:
                answers[key[1]].add((r["trips"], r["tip_checksum"]))
                assert 0 < int(r["first_us"]) <= int(r["total_us"])
        for label, start in (("Parquet", 0), ("Vortex", 2)):
            pairs = [trial[start:start+2] for trial in trials]
            print(*key, label, *(round(median(int(r[side]["total_us"]) for r in pairs) / 1000, 2)
                                 for side in [0, 1]), f"{delta(pairs, 'total_us'):+.2f}%")
    for name, trials in [("taxi-concurrent", 4), ("taxi-dense-confirmation", 8)]:
        extra = dict(matched(name, ["backend", "workload"], ["round"], arms, trials, "engine"))
        assert set(extra) == (set(groups) if trials == 4 else {("s3", "dense")})
        for key, group in extra.items():
            for trial in group:
                answers[key[1]].update((r["trips"], r["tip_checksum"]) for r in trial)
            if trials == 8:
                for label, start in (("Parquet", 0), ("Vortex", 2)):
                    pairs = [trial[start:start+2] for trial in group]
                    print("Repeat", label, f"{delta(pairs, 'total_us'):+.2f}%")
    assert all(len(values) == 1 for values in answers.values())


if __name__ == "__main__":
    fixed()
    scaling()
    dictionary("dictionary", "dictFinal")
    dictionary("dictionary-reviewed", "dictReviewed")
    taxi()
