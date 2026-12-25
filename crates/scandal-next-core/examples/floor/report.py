"""Per-batch counts and median control CPU divided by median scan CPU."""
import csv
import sys
from collections import defaultdict
from statistics import median

groups = defaultdict(list)
for path in sys.argv[1:]:
    with open(path) as stream:
        for r in csv.DictReader(stream):
            if r["w"] != "w":
                groups[r["shape"], r["w"], r["mode"]].append(r)

print("shape  w  mode       kept   us/batch    locks   wakes    allocs   moves  submits")
for (shape,w,mode), rows in groups.items():
    if mode == "raw":
        continue
    counts = [r for r in rows if int(r["locks"])]
    timed = [r for r in rows if not int(r["locks"])]
    def per(sample, key):
        return median(int(r[key])/int(r["n"]) for r in sample)
    line = f"{shape:6} {w:2} {mode:8}"
    if timed:
        core = per(timed,"core")
        line += f" {100*per(groups[shape,w,'raw'],'core')/core:6.1f} {core/1000:10.2f}"
    if counts:
        for key in ("locks","wakes","allocs","moves","submits"):
            line += f" {per(counts,key):8.3f}"
    print(line)
