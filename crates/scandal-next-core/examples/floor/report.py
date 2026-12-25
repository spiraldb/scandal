"""Reads the lines that `floor` printed (files given as arguments) and prints, for each shape and
number of workers, what each variant keeps of the control and what it does for each batch."""
import csv
import sys
from collections import defaultdict
from statistics import median

for path in sys.argv[1:]:
    wall, core, counts = defaultdict(list), defaultdict(list), {}
    for row in csv.DictReader(open(path)):
        if row["shape"] == "shape":
            continue
        key = (row["shape"], int(row["w"]), row["variant"], int(row["packet"]) if row["variant"] != "raw" else 0)
        wall[key].append(int(row["ns"]) / int(row["n"]))
        core[key].append(int(row["core"]) / int(row["n"]))
        counts[key] = row
    print(f"{path}: kept is the control over the variant in %, medians, by time on cores (all threads) and by wall")
    print("time (lo and hi: the slowest and fastest scan of the variant). over: ns on cores for a batch above the")
    print("control. The rest is counted for a batch.")
    print("shape  w variant            packet   core   wall    lo    hi    over  slots   asks  locks  wakes allocs  parks packets")
    for key, times in wall.items():
        shape, w, variant, packet = key
        if variant == "raw":
            continue
        raw, row = (shape, w, "raw", 0), counts[key]
        per = lambda field: int(row[field]) / int(row["n"])
        base = median(wall[raw])
        print(
            f"{shape:5} {w:2} {variant:18} {packet:6} {100 * median(core[raw]) / median(core[key]):6.1f} {100 * base / median(times):6.1f} "
            f"{100 * base / max(times):5.1f} {100 * base / min(times):5.1f} {median(core[key]) - median(core[raw]):7.0f} {per('slots'):6.1f} "
            f"{per('asks'):6.1f} {per('locks'):6.1f} {per('wakes'):6.2f} {per('allocs'):6.2f} {per('parks'):6.3f} {per('packets'):7.3f}"
        )
    for (shape, w, variant, _), times in wall.items():
        if variant == "raw":
            on = core[(shape, w, variant, 0)]
            print(f"control {shape} {w}: {median(on):.0f} ns on cores for a batch ({min(on) / median(on):.3f} to {max(on) / median(on):.3f}), wall x workers {w * median(times):.0f}")
    print()
