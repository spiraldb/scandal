# Core build 4

Wanted in seam, smallest first
- Let Layout reserve the slot, input and span lists.
- Expose a legal cut with estimated decode ns. Scan::with_division takes that offer for now.
- Bring Ask::Fail and Standings to this checkout for the two new judge trials.

The core is 2,957 lines by loc.py excluding seam, tests and Loom models. The target was about 2,000.
Scan uses the bank's one event count. Stages, output and credit signal their own changes.
Claim by rank then row, or by row alone when ordered. Exploration counts outstanding device packets.
A grant waits for landed work to finish. A grant racing completion lost a wake before the finish fence.
Cut tells both halves of pending slots. Equal repeat asks replay an answer. Unequal ones fail.
The last scope queues its spans for I/O. Joining covers touching and overlapping ranges only.
Link fits from three samples. Read debt checks waiters on refusal. Values charged after allocation can
overdraw behind the head until scope exit or output handoff. No global sibling key check.

Ohm release, LTO off, 16 codegen units. Counts first, then quiet.sh on node 1 for both worker counts.
318 slots used 23 allocations including list growth and payload. Median thread CPU at 1 / 32 workers
was 8.33 / 13.85 µs. No per-slot shared recipe writes. The preallocated model reached 3.19 µs.
122,880 rows, eight legal runs, 8 ms of calibrated decode, one 64 KiB read and one keyed opening.
Peak was 8 resident and 8 with a device in all three runs. Running one child before returning wake
permits to the host had left as few as five active. A broadcast now returns before decoding.

All 28 floor comparisons miss. Three rotations, median summed thread CPU µs per batch, control / scan %.
Each side then gives dry counts per batch for locks, queue locks, output locks, allocations, foreign frees,
worker wakes and shared writes. Writes count selected shared lock/unlock, publication and atomic stores,
a lower bound excluding reference counts. Dry runs used 512 batches. Timings used 4 × shape.batches().
The original control runs the same private steps. Synthetic buffers stand for zeroes. The device adds a
thread. All rows checked batch fingerprints, counts, byte totals and credit. Adjacent reads can join.

    Shape w raw | resident µs % locks queue out alloc foreign wakes writes | device in same order
    Large 16 141.8 | 172.1 82.4% 25.7 8.5 1.0 35.4 17.2 0.2 40.6 | 174.4 81.3% 26.0 9.1 0.9 35.4 17.2 0.2 41.4
    Small 16 197.1 | 229.4 85.9% 28.0 10.3 1.1 36.8 16.3 0.2 46.1 | 234.9 83.9% 28.3 10.0 1.1 37.0 18.1 0.2 46.9
    Dict 16 142.2 | 195.0 72.9% 45.2 11.3 1.0 48.7 24.9 0.2 55.4 | 200.6 70.9% 45.3 11.3 1.1 48.9 26.1 0.2 56.3
    More 16 144.0 | 193.8 74.3% 38.8 12.3 0.9 50.6 25.7 0.2 56.5 | 202.9 71.0% 40.1 13.2 0.9 50.8 27.7 0.2 59.1
    Wide 16 1170.7 | 1759.3 66.5% 587.3 37.8 4.6 438.5 34.9 0.3 980.9 | 1788.1 65.5% 588.2 38.4 4.5 441.8 42.7 0.3 984.3
    Files 16 5.9 | 34.6 17.0% 28.6 9.3 0.7 32.1 19.5 0.2 44.6 | 36.8 16.0% 27.8 8.8 0.6 31.3 19.9 0.2 42.2
    Whole 16 5.9 | 26.7 22.1% 27.9 8.9 0.7 23.6 14.7 0.2 42.8 | 27.3 21.6% 27.0 8.1 0.6 23.2 13.7 0.2 40.4
    Large 32 141.8 | 174.0 81.5% 27.9 10.8 1.0 36.0 18.2 0.3 45.7 | 174.4 81.3% 24.4 7.7 0.9 35.0 18.5 0.2 37.7
    Small 32 198.7 | 229.7 86.5% 27.6 9.4 1.2 36.9 17.3 0.2 45.3 | 232.7 85.4% 27.8 9.3 1.2 37.0 19.2 0.2 45.8
    Dict 32 142.5 | 195.0 73.1% 45.3 11.5 1.0 48.7 25.9 0.2 55.5 | 199.5 71.4% 45.0 11.7 1.0 48.8 26.5 0.3 56.5
    More 32 144.0 | 192.7 74.7% 42.2 14.1 1.0 51.9 26.7 0.2 64.3 | 199.3 72.2% 40.7 13.5 0.9 51.4 29.1 0.3 61.3
    Wide 32 1172.1 | 1758.4 66.7% 585.1 35.8 4.5 447.6 43.8 0.2 975.5 | 1799.6 65.1% 585.6 36.3 4.5 447.8 50.1 0.3 978.8
    Files 32 5.9 | 33.9 17.5% 28.9 9.0 0.9 32.7 20.2 0.2 45.7 | 32.3 18.3% 28.5 9.0 0.7 32.1 20.7 0.2 44.2
    Whole 32 5.9 | 28.8 20.6% 27.5 8.5 0.7 23.4 15.0 0.2 42.0 | 29.9 19.9% 28.2 9.2 0.6 23.5 15.3 0.3 42.9

Separate three-rotation profile with FLOOR_ROLES=1 at 32 workers, medians in µs within that session.
Explore / I/O / landing / CPU less control cost 8.7 / 10.7 / 1.5 / 11.2 on resident Large,
9.7 / 8.8 / 1.0 / 7.5 on Files and 141 / 219 / 17 / 237 on Wide. Device Wide cost 143 / 231 / 17 / 248.
Turn costs include claims. I/O serializes extent and credit changes. CPU parks and resumes scopes.
Output takes about one lock per Large batch. Queue transfers, per-read work and foreign frees dominate
the counts. Memory often leaves on a different worker. The measured parts alone omit those transfers.

Tested the serial and threaded toy cases, 160 Parquet and 160 Vortex queries at 1, 2, 8 and 32 workers
with shuffled landings, equal batches, bytes and recipe counts. 12 Tokio tests and 21 Loom models passed.
The judge uses the concurrent Core trait from 0b772ccc with the compatible script from 82d455e0.
128 catalogue seeds, 2,000 generated trials and concurrent turns at all four widths passed.
Fail and Observe need the newer seam. RULES excludes the old engine and its generated_cases.
Automatic review blocked wholesale replacement of the old scenario tests. Their independent reference
and bank checks still run, with obsolete bridge sources retained separately pending approval.
