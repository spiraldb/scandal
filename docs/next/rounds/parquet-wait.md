# Checking the Parquet wait at b36f43751

DataFusion, eight workers, cursor / current Scandal in the same Ohm
release compare binary. The large wait in joined22/losses.csv did
not repeat. Its own later paired.jsonl gives wall ratios of 0.950
and 0.977 for C33 and C34. Here both were within ab.py's roughly
5% wall resolution. Both used slightly more CPU. There is no measured
idle interval to repair. The original cause remains unknown.

| Query | Wall | CPU |
|---|---:|---:|
| C33 | 1.034 | 1.060 |
| C33, four files | 0.988 | 1.099 |
| C34 | 1.024 | 1.069 |
| C36 | 0.513 | 0.885 |
| C40 | 0.443 | 0.771 |
| T21 | 1.001 | 1.002 |
| T6 | 1.000 | 1.079 |
| C21 | 0.842 | 0.945 |

C33 and C34 each took 1,125 reads / 2,074 MB against 1,024 / 2,136 MB.
On four files both C33 plans sent partial URL counts to eight hash
partitions, with 0% reported row skew and no spills. The cursor handed
over 1,175,085 rows against 1,137,232. Repartition reported 427.5 MB
against 208 MB of output. This metric can count shared string buffers
repeatedly. It does not establish a wait or a copying cost.

C36 and C40 kept the same partial/final plan and read 38 and 19 MB
against 101 and 82 MB. T21 kept the same five joins. In the plan
capture the cursor narrowed supplier to 411 rows before joining
lineitem, cutting the first join output from 1.83 M to 75,870.
The controls showed no repeated wait. One T6 wall ratio reached 3.086.

From /mnt/nvme/sn/bench/j15plan/idle with compare next to bench.py,
run `python3 bench.py PC33 100 1 1` and likewise PC34. The short loop
was `python3 bench.py PC33 4 5 3`. The others used 100 5 3 with PC36,
PC40, PT21, PT6 and PC21. The helper runs ab.py -w 8, old then cursor.
No per-worker trace or scheduler change without a repeatable wall loss.

Targeted grouping and DataFusion host tests passed. No full suites or clippy.
