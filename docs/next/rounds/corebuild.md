# Keyed core through step 4

The core has 1,727 non-test lines by loc.py. All 38 bound trial variants pass.
All 28 floor comparisons miss the bar. The largest gap is on ten-row files.

## Execution

A scan owns keyed blocks, one frontier ordered by root row and packet rings for
issue, landing and CPU. The output lock also protects the frontier. Explorers
claim a packet and can keep newly split children within that claim. The window
uses issue high cover in packets, with at least 16 per worker for small batches.
A piece over 1 ms with legal cuts divides below one CPU wave with spare workers.
Both sides pin a shared opening and can run in separate turns even if it wakes both.
The I/O role alone borrows the extent table, handles eviction and submits once
per nonempty packet. The last close releases the table. The bank grants slots
in refusal order. Credit, low marks and end reach the same scan event count.
Hosts retain Worker, deliver take_wakes permits and drain output. CPU service
and mean flight after one wave determine cover. Workers stay until high or blocked.

## Judge

SCENARIO_CASES=20000 cargo +ohm test -p scandal-next-core, test opt-level 1.
The cumulative bridge checks every bound variant at every seed, including Divide,
JoinTiming and FailedCharge. Join observes a registered sleep key. The paired
scenario generator uses persistent workers. Four target-scoped Loom models pass.
The two-row trial first_required_failure_precedes_a_ready_decode_error exposes
a D35 dependency. D61 alone lets CPU report error 2 before landing error 1.
A pending failure must settle its required edges before later work is eligible.
An ordered limit can still discharge a later failure. Optional failures mean unknown.

- 13 pending. No lattice supplies decisions for all rows in a projection segment.
- 14 and 15 check the scan's trip price and Link samples at 2 MiB or 1 ms.
  Link samples are explicit. No lattice buys evidence with those prices yet.
- 16 checks sparse pages, a split through a page and root positions. The bridge
  uses initial tightening and immutable masks for deletes and filtering.
- 17 pending for all three cases. Dict, expression choice and D62 ranges are absent.
- 18 passes for scope release. Pressure can evict idle reads but cannot discard
  and remake a single decoded entry inside a live scope. That case is pending.

## Floor

One quiet.sh session with Ohm release, LTO off, 16 codegen units. Counts first
with private work disabled. Each row gives successful core locks, worker wakes,
allocations including reallocations, role changes and submissions per batch.
Then median summed thread CPU µs per batch and control / scan in percent over
three alternating rounds. 16 uses node 1 and its memory, 32 the machine.
The device is an extra thread. Resident submissions land on the issuing worker.
The control runs the same private steps at 438 per µs. One role decision costs
23 ns in each timing run. Values, batch counts, reads, bytes and balance checked.
The floor uses no optional cuts. Divided pieces have separate CPU packets.

```text
shape   w path      locks wakes  allocs moves submit control    scan kept%
Large  16 resident   70.0 0.010   120.5 0.120  0.217   141.7   272.6  52.0
Large  16 device     70.2 0.008   120.6 0.125  0.222   141.7   281.0  50.4
Large  32 resident   70.4 0.017   120.6 0.165  0.222   141.2   763.1  18.5
Large  32 device     70.7 0.026   120.7 0.115  0.226   141.2   727.3  19.4
Small  16 resident   73.3 0.008   122.0 0.176  0.286   196.9   342.5  57.5
Small  16 device     73.3 0.005   122.0 0.168  0.287   196.9   345.0  57.1
Small  32 resident   73.7 0.016   122.1 0.177  0.292   197.1   813.1  24.2
Small  32 device     73.7 0.017   122.0 0.158  0.290   197.1   783.0  25.2
Dict   16 resident   88.3 0.007   136.2 0.393  0.348   142.0   282.8  50.2
Dict   16 device     88.7 0.010   136.3 0.436  0.358   142.0   287.9  49.3
Dict   32 resident   88.7 0.016   136.3 0.370  0.360   141.6   796.7  17.8
Dict   32 device     88.8 0.019   136.3 0.401  0.348   141.6   790.8  17.9
More   16 resident  115.3 0.013   183.2 0.329  0.657   143.8   389.5  36.9
More   16 device    115.5 0.011   183.2 0.290  0.660   143.8   392.0  36.7
More   32 resident  116.2 0.018   183.3 0.342  0.675   143.3  1091.5  13.1
More   32 device    116.0 0.034   183.3 0.324  0.669   143.3  1139.5  12.6
Wide   16 resident  984.9 0.154  3469.4 1.041  2.000  1169.4  2849.8  41.0
Wide   16 device    984.9 0.127  3469.6 1.002  2.000  1169.4  2846.8  41.1
Wide   32 resident  986.1 0.129  3469.5 1.594  2.000  1173.4  4162.1  28.2
Wide   32 device    986.1 0.123  3470.7 1.227  2.000  1173.4  4159.4  28.2
Files  16 resident   57.0 0.002    99.0 0.018  0.023     5.9   206.0   2.9
Files  16 device     57.0 0.002    99.0 0.014  0.024     5.9   210.2   2.8
Files  32 resident   57.2 0.007    99.0 0.021  0.025     5.9   682.7   0.9
Files  32 device     57.1 0.005    99.0 0.021  0.025     5.9   711.9   0.8
Whole  16 resident   40.8 0.002    55.7 0.017  0.024     5.9   149.5   4.0
Whole  16 device     40.7 0.002    55.7 0.014  0.023     5.9   149.2   4.0
Whole  32 resident   40.7 0.008    55.7 0.019  0.023     5.9   514.9   1.2
Whole  32 device     40.8 0.006    55.7 0.020  0.024     5.9   506.3   1.2
```

Large and Small pay for per-cell vectors, binding and repeated output checks.
Dict adds four shared inputs per batch. More crosses three read waves. Wide
binds 105 columns and allocates over 3,469 times. Files and Whole buy only
about 6 µs of work with 57 and 41 locks. Both average about 0.024 submissions.
Wakes and moves are rare on files. Similar counts cost far more
on two nodes. Shared lock contention is likely, but counts cannot apportion
that increase. The bars are 95%, or 90% for Files and Whole.
