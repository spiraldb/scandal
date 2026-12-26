"""Reads the lines that `lock` printed (files given as arguments) and prints one row per shape and
number of workers: what each variant keeps of the control, and what the lock cost."""
import csv
import sys
from collections import defaultdict
from statistics import median

timed, traced = defaultdict(list), {}
for path in sys.argv[1:]:
    for row in csv.DictReader(open(path)):
        if row["shape"] == "shape":
            continue
        key = (row["shape"], int(row["w"]), row["mode"], int(row["packet"]))
        if row["trace"] == "true":
            traced[key] = row
        else:
            timed[key].append(int(row["ns"]) / int(row["n"]))

shapes = ["Large", "Small", "Dict", "More", "Files"]
variants = sorted({key[2:] for key in timed if key[2] != "raw"})
print("kept: median time per batch of the control over that of the variant, in %")
print("shape  w   raw k/s | " + " ".join(f"{mode}{packet // 1000}ms".rjust(9) for mode, packet in variants))
for shape in shapes:
    for w in sorted({key[1] for key in timed if key[0] == shape}):
        raw = median(timed[(shape, w, "raw", 0)])
        kept = [100 * raw / median(timed[(shape, w, *v)]) if timed.get((shape, w, *v)) else float("nan") for v in variants]
        print(f"{shape:5} {w:2} {1e6 / raw:9.1f} | " + " ".join(f"{k:9.1f}" for k in kept))

print()
print("traced: S sections per batch, J jobs per packet, H50/H99 ns a section was held, U % of elapsed time held,")
print("h ns held per job crossing (held / (tasks taken + reports)), B ns held per batch, W % of worker time")
print("waiting for the lock, I % parked, D99 ns the device waited at the 99th percentile, K wakes per batch")
print("shape  w  variant      S     J    H50     H99     U      h       B     W     I     D99     K")
for shape in shapes:
    for (name, w, mode, packet), row in sorted(traced.items()):
        if name != shape:
            continue
        g = lambda field: int(row[field])
        n, held, wall = g("n"), g("held"), g("ns")
        crossings = max(1, g("tasks") + g("reports"))
        print(
            f"{shape:5} {w:2} {mode + str(packet // 1000) + 'ms':9} {g('sections') / n:6.2f} {g('tasks') / max(1, g('packets')):5.1f} "
            f"{g('p50'):6} {g('p99'):7} {100 * held / wall:5.1f} {held / crossings:6.0f} {held / n:7.0f} "
            f"{100 * g('wait') / (w * wall):5.1f} {100 * g('idle') / (w * wall):5.1f} {g('dwait99'):7} {g('wakes') / n:5.2f}"
        )
