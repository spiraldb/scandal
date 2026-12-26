"""Summarize three rotating pairs and the separate counts run."""
import csv
import statistics
import sys
from pathlib import Path

root = Path(sys.argv[1])
timing, physical = sys.argv[2:] or ("final", "count")


def load(prefix, width):
    with (root / f"{prefix}-{width}.csv").open() as f:
        rows = list(csv.DictReader(f))
    data = {}
    for row in rows:
        key = row["shape"], row["mode"], int(row["rep"])
        assert key not in data
        data[key] = {k: int(v) / int(row["n"]) for k, v in row.items()
                     if k not in ("shape", "mode")}
    return data


for width in (1, 8, 32):
    if width == 8 and not (root / f"{timing}-8.csv").exists():
        continue
    timed = load(timing, width)
    counts = load(physical, width)
    for shape in ("Large", "Small", "Dict", "Wide", "Files"):
        def cost(mode, rep):
            return timed[shape, mode, rep]["ns"] / 1000
        control = [cost("raw", rep) for rep in range(3)]
        cells = [f"{shape} {width}", f"{statistics.median(control):.1f}"]
        for mode in ("resident", "device"):
            delta = statistics.median(cost(mode, rep) - control[rep] for rep in range(3))
            values = [statistics.median(counts[shape, mode, rep][k] for rep in range(3))
                      for k in ("locks", "alloc", "transfers", "migrations", "packets")]
            cells += [f"{delta:+.1f}", " / ".join(f"{v:.2f}" for v in values)]
        if ("Wide", "direct", 0) in timed:
            if shape == "Wide":
                direct = statistics.median(cost("direct", rep) - control[rep] for rep in range(3))
                cells.append(f"{direct:+.1f}")
            else:
                cells.append("—")
        print("| " + " | ".join(cells) + " |")
