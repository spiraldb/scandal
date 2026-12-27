# Feeding the cursor

First comparison, 5ab8a297f to f2b1773ac. Three alternating rounds on node 1, 8 workers,
Ohm binaries kept by the numbers experiment. SQL answers matched. Median reads and decimal MB.

| SQL | reads | MB | minor faults, thousands |
|---|---:|---:|---:|
| DuckDB V-C22 | 2783 → 4233 | 2293 → 2295 | 93 → 83 |
| DataFusion V-C20 | 1522 → 4721 | 1831 → 1830 | 45 → 27 |
| P-C20 | 1141 → 1141 | 2074 → 2074 | 322 → 389 |
| P-T1 | 113 → 223 | 52 → 52 | 32 → 28 |
| P-T6 | 239 → 214 | 48 → 48 | 20 → 25 |

P-top at one worker changed the work itself, from 46 to 79 MB and 33 to 50 handoffs.
P-C20 cannot be explained by a change in read count. Attribution in progress.

Temporary traces in /mnt/nvme/sn/bench/feed (told and ab). One scan each, separate from timings.
W is the beginning of the turn that first wants a span, I issue, R span to read, L issue/start/finish.
Of separately read neighbours within 63 bytes (to count alignment), V-C20 had 2072 in the same
issue, 653 more by actual start, 607 during service. The old counts were 37, 111 and 2.
V-C22 had 999 splits at the share and 532 at the gap. P-T1 had 123 adjacent splits at the share.
P-C20 had 900 opens in both runs but gaps after Idle grew from 151 to 2498 summed worker ms.
P-top opened 76 → 128 pages. Reverting cuts, test order, missing-byte price or footer lead alone
didn't move 79 MB. Keeping the next turn supplied *plus* a refill restored 46 MB in the first trial.
That trial also showed why an unconstrained slope is unsafe for gaps. P-T6 read up to 669 MB when
the fitted marginal cost was zero. Discarded.
