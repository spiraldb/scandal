"""Reads the lines that `floor` printed (files given as arguments) and prints, for each shape and
number of workers, what each variant keeps of the control and what it does for each batch."""
import csv
import sys
from collections import defaultdict
from statistics import median

for path in sys.argv[1:]:
    timed, counts, control = defaultdict(list), {}, defaultdict(list)
    for row in csv.DictReader(open(path)):
        if row["shape"] == "shape":
            continue
        key = (row["shape"], int(row["w"]))
        per = int(row["ns"]) / int(row["n"])
        if row["variant"] == "raw":
            control[key].append(per)
        else:
            timed[(*key, row["variant"], int(row["packet"]))].append(per)
            counts[(*key, row["variant"], int(row["packet"]))] = row
    print(f"{path}: kept is the median time per batch of the control over that of the variant; lo and hi from the")
    print("fastest and slowest scans of the variant against the median control; the rest is per batch")
    print("shape  w variant            packet  kept%    lo    hi  over ns  slots   asks  locks  wakes allocs  parks packets")
    for (shape, w, variant, packet), times in timed.items():
        raw, row = median(control[(shape, w)]), counts[(shape, w, variant, packet)]
        per = lambda field: int(row[field]) / int(row["n"])
        print(
            f"{shape:5} {w:2} {variant:18} {packet:6} {100 * raw / median(times):6.1f} {100 * raw / max(times):5.1f} {100 * raw / min(times):5.1f} "
            f"{w * (median(times) - raw):8.0f} {per('slots'):6.1f} {per('asks'):6.1f} {per('locks'):6.1f} {per('wakes'):6.2f} {per('allocs'):6.2f} {per('parks'):6.3f} {per('packets'):7.3f}"
        )
    for (shape, w), times in control.items():
        print(f"control {shape} {w}: {w * median(times):.0f} ns of a worker for a batch, {min(times) / median(times):.3f} to {max(times) / median(times):.3f} of the median")
    print()
