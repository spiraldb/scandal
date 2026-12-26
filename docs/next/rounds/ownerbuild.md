# Owner build

One gate commits a lease, an issue, a landing or End. Workers hold private rights for up to a millisecond.
A divisible region can split. Sealing certifies private positions. Aliases declare reach in root rows.
The directory keeps each shared answer until its last possible user closes. Ordered failure preserves the
prefix through Ask::Fail. Lost leases and cancellation end immediately. A read settles only its own flight.
The bank wakes actual peers outside both locks. Only head demand can borrow. Joining stays within a grant
to isolate failures. Direct needs precede evidence at equal head priority. Ahead remains off.
Seed 1211 requires success through concurrent binds, 2692 expires failures at last use, 2415 checks aliases.
A weight learned after allocation can overdraw. Zero-weight aliases of the same Value retain its charge.

## Wide
Prediction before instrumentation — repeated searches of parked slots and retained extents under the gate dominate.
One read was priced as one worker’s supply. A wave starting at 32 reads split 104-read projections into
partial returns. Each issue rebuilt and sorted outstanding holes. Each landing searched the parked graph again.
One issuer now fills the mark in parked grants. The last physical landing releases the grant. The bank still
checks every read. Drained private grants leave issue until repark. Shared makers may still append More.
Returning borrowers also rewrote all retained extents. Group pins by the leases still binding at release.
Only the last borrower revisits those ranges, including splits. Equal masks merge. No new execution concept.
Still 37 (35 in core-owner plus event count and sleep key). Existing park generation identifies a flying grant.
The direct Wide reader runs the same calibrated work, sends 1 then 104 spans through a channel and waits
for lengths. At 32 it paid 1.189 ms total, 24 µs over raw including 11 µs on the device thread.
Separate quiet.sh profile at 32, three runs of 1,024. Mean excess CPU was 4.93 ms with probes, 1.72 with
grant accounting alone, 1.17 after both changes. Applied to 4.17 ms, roughly 65% (2.71 ms) and 11% (0.47 ms).
Issue::take 1.33→0.05 ms, sort/join outside 0.85→0.02, Live::wake 0.92→0.08, Io::finish 0.20→0.04.
Gate hold 2.95→0.51 ms CPU. Acquisition CPU bounds spinning at 0.28→0.13 ms, off CPU 22.8→11.1 ms summed.
Gate futex waits/wakes under strace (128 batches) 63/55→25/22 per batch. Idle after wake 9.04→3.62.
One simultaneous issuer maximum, 2995→105 holes sorted per batch. No column payloads to cool. Migrated
versus local full decode after the change cost 1.265 vs 1.250 ms outside the gate. perf denied cache counters.

## Paired floor
Ohm 1.100.0-18 release, LTO off, 16 units. Before f3abf98b → after. First three counts rotations of 512,
then three rotations of 1,024 per arm in one quiet.sh session. Median summed thread CPU µs per batch.
Deltas subtract the same rotation's raw. Remaining columns are dry device counts per batch, including bank locks.

| Shape W | Raw | Resident Δ | Device Δ | Locks | Parks | Migrations | Packets | Reads |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Large 1 | 132.8→133.4 | 5.1→5.0 | 17.8→17.9 | 4.51→4.50 | 1.00→1.00 | 0.00→0.00 | 0.25→0.25 | 1.00→1.00 |
| Small 1 | 185.0→186.3 | 5.0→5.1 | 19.4→18.7 | 4.55→4.51 | 1.02→1.00 | 0.00→0.00 | 0.25→0.25 | 1.00→1.00 |
| Dict 1 | 133.7→134.6 | 6.9→6.7 | 31.7→32.5 | 17.49→17.65 | 1.31→1.19 | 0.00→0.00 | 1.03→1.06 | 4.17→4.23 |
| Wide 1 | 1095.7→1101.7 | 190.8→177.3 | 483.3→507.7 | 29.00→29.00 | 2.00→2.00 | 0.00→0.00 | 2.00→2.00 | 105.00→105.00 |
| Files 1 | 5.4→5.5 | 3.4→3.3 | 12.3→12.7 | 2.18→2.18 | 2.00→2.00 | 0.00→0.00 | 0.02→0.02 | 2.00→2.00 |
| Large 8 | 134.2→134.6 | 6.6→9.3 | 48.7→44.2 | 4.05→3.70 | 1.00→1.00 | 0.86→0.84 | 0.13→0.12 | 1.00→1.00 |
| Small 8 | 190.8→189.6 | 7.6→7.5 | 49.0→45.2 | 4.55→4.25 | 1.00→1.00 | 0.85→0.82 | 0.13→0.14 | 1.00→1.00 |
| Dict 8 | 134.5→135.3 | 20.6→17.2 | 117.9→113.0 | 13.62→13.69 | 1.64→1.59 | 1.27→1.23 | 0.32→0.36 | 3.88→3.95 |
| Wide 8 | 1102.7→1106.9 | 240.6→243.6 | 2744.3→875.0 | 65.99→29.63 | 4.03→2.00 | 2.97→1.39 | 3.19→1.54 | 105.00→105.00 |
| Files 8 | 5.7→5.6 | 5.3→5.7 | 48.9→36.9 | 2.49→2.43 | 2.00→2.00 | 1.25→1.75 | 0.02→0.02 | 2.00→2.00 |
| Large 32 | 142.4→141.0 | 13.5→12.3 | 102.8→63.6 | 4.41→4.01 | 1.00→1.00 | 0.94→0.93 | 0.07→0.08 | 1.00→1.00 |
| Small 32 | 196.0→196.3 | 12.9→13.9 | 107.1→72.0 | 5.20→4.30 | 1.00→1.00 | 0.92→0.92 | 0.09→0.06 | 1.00→1.00 |
| Dict 32 | 141.6→141.6 | 68.0→69.9 | 235.7→155.5 | 14.06→13.88 | 1.90→1.82 | 1.70→1.60 | 0.15→0.13 | 3.67→3.83 |
| Wide 32 | 1165.3→1165.4 | 278.4→290.0 | 4126.6→982.6 | 64.47→26.72 | 4.12→2.00 | 3.31→1.54 | 2.88→0.79 | 105.00→105.00 |
| Files 32 | 6.0→5.9 | 8.1→8.1 | 88.7→60.9 | 3.45→3.22 | 2.00→2.00 | 1.65→1.50 | 0.01→0.02 | 2.00→2.00 |

Checked fingerprints, disjoint coverage, makers and final credit. Bytes in shape order were 262144, 262144,
264192, 6881280 and 1160. Recipes were 6, 6, 6.5, 318 and 5. Resident issued zero. Dict joins vary by grant.
Wide at one worker added 24 µs to device overhead. At 32 it still pays nearly 1 ms above raw.
CSVs and diagnostics in /mnt/nvme/sn/bench/ownerwide. Run examples/floor/report.py DIR final final-count.
Passed generated_scan 20,000 seeds, generated_parallel 2,000 each at 2/8/32, core counts tests and seven Loom
models at two preemptions. Arrow, DuckDB, Lance, Parquet (including nested) and Vortex matched Serial on rows,
bytes and recipes at 1/2/8/32 in both landing orders. No full workspace, unrestricted Loom or independent review.
