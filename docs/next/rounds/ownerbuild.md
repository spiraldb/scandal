# Owner build

Scan now lives in scandal-next-core/src/engine. One gate commits a lease, a set of reads, a landing or End.
The existing bank arbitrates between scans. A grant wakes the actual peer outside both gate and bank.
A worker holds private rights, waits and a closed prefix for up to a millisecond between region boundaries.
The host can supply batch cost and regular grain. A long recipe cannot be preempted. Rank keeps single claims.
A divisible region can split. Sealing certifies unique private positions. Aliases declare their reach in root rows.
The directory holds each shared answer while any open interval intersects its reach. Even equal ranges can be aliases.

## Corrections to the design and prototype
- The judge requires the ordered prefix through Ask::Fail. A failed emit is a region result and the host can stop.
  Lost leases and cancellation instead end immediately, including behind a gap.
- A serial completion needs the flight identity. A retired read can otherwise answer a new flight at the same address.
- Seed 1211 interleaved More, resident lookup and last release. Keep successful backing through concurrent binds.
  Failure must expire with its last user. Keeping it for the same interval gave stale errors on seeds including 2692.
- Seed 2415 exposed a missing reach in generated placements. The judge now requires one maker across aliases and rejects refusal.
- The I/O lease snapshots parked holes, sorts and joins outside, then validates position, park generation and extent.
  Join within a grant. Joining independent grants let a device failure spread to unrelated regions.
  Direct needs precede admitted evidence at equal head priority. A weaker span-only offer belongs here. Ahead is off.
- Repeated dictionary pages use one placed values plan. Deduplicate pending notices as well as makes.
  Zero-weight aliases of the same Value retain its charge. Independent wrappers still rely on declared weights.
  A weight learned after allocation can overdraw. Refund retired device backings together after leaving the gate.

## Count and checks
Using core-owner's 26 common concepts, add gate, lease, binding, seal, directory, edge, pin, issue order and rate.
Retain event count and sleep key for registration and retained wake permits. Total 37, formerly 46.
The park generation validates an issue snapshot. The worker mask records which leases still hold a backing pin.
No second delivery order, stage packets, promotion protocol, per-worker table or prototype remains.
Ohm 1.100.0-18. Reader and Tokio builds needed both trust settings unset and -Zohm-defaults=no for custom-labels.
Scan and Stepped passed 20,000 seeds each. Parallel passed 4,000 each at 2, 8 and 32 workers.
Seven Loom models passed with two preemptions, including the real gate on issue versus cancel and landing versus sleep.
Division shared one 65,536-byte opening across eight pieces with at least six simultaneous decoders in both modes.
Arrow, DuckDB, Lance, Parquet including nested, and Vortex matched Serial on rows, bytes and recipes.
Both landing orders ran at 1, 2, 8 and 32 workers. Parquet and Vortex added 160 random-order queries each.
Tokio passed 13 active device tests including mixed origins, shutdown and cancellation. No old engine suite,
ignored timing tests, full workspace run, unrestricted Loom or independent architectural review.

## Floor
Ohm release, LTO off, 16 units. First three counts rotations of 512 batches, checking exact byte coverage,
fingerprints, makers and final credit. Then three rotations of 1,024 batches per arm in one quiet.sh session.
Median summed thread CPU µs per batch. Deltas pair each arm with its own raw control in the same rotation.
Counts are median mutex acquisitions / allocations / parks / migrations / device packets per batch.

| Shape and workers | Raw | Resident Δ | Resident counts | Device Δ | Device counts |
|---|---:|---:|---|---:|---|
| Large 1 | 133.3 | +4.7 | 1.01 / 28.75 / 0.00 / 0.00 / 0.00 | +17.3 | 4.55 / 38.44 / 1.02 / 0.00 / 0.25 |
| Small 1 | 186.1 | +5.7 | 1.01 / 28.75 / 0.00 / 0.00 / 0.00 | +18.3 | 4.58 / 38.52 / 1.02 / 0.00 / 0.26 |
| Dict 1 | 134.3 | +6.5 | 6.01 / 35.13 / 0.00 / 0.00 / 0.00 | +33.0 | 17.66 / 59.36 / 1.29 / 0.00 / 1.05 |
| Wide 1 | 1096.6 | +181.8 | 4.01 / 396.00 / 0.00 / 0.00 / 0.00 | +463.5 | 29.00 / 676.11 / 2.00 / 0.00 / 2.00 |
| Files 1 | 5.5 | +3.3 | 0.04 / 25.12 / 0.00 / 0.00 / 0.00 | +12.3 | 2.18 / 32.37 / 2.00 / 0.00 / 0.02 |
| Large 32 | 141.9 | +13.3 | 1.42 / 28.78 / 0.00 / 0.00 / 0.00 | +109.4 | 4.55 / 36.64 / 1.00 / 0.93 / 0.07 |
| Small 32 | 197.3 | +13.8 | 1.53 / 28.78 / 0.00 / 0.00 / 0.00 | +103.9 | 5.07 / 37.02 / 1.00 / 0.94 / 0.09 |
| Dict 32 | 142.3 | +67.6 | 7.54 / 34.88 / 0.11 / 0.10 / 0.00 | +225.9 | 14.28 / 54.01 / 1.84 / 1.64 / 0.13 |
| Wide 32 | 1170.1 | +312.0 | 5.44 / 395.76 / 0.00 / 0.00 / 0.00 | +4171.5 | 55.93 / 745.77 / 2.74 / 2.30 / 2.14 |
| Files 32 | 5.8 | +7.6 | 0.30 / 25.12 / 0.00 / 0.00 / 0.00 | +86.1 | 2.97 / 32.40 / 2.00 / 2.00 / 0.02 |

Device reads per batch at 1 / 32 workers in table order were 1/1, 1/1, 4.23/3.78, 105/105 and 2/2.
Bytes were 262144, 262144, 264192, 6881280 and 1160. Recipes were 6, 6, 6.5, 318 and 5. Resident issued zero.
Large and Files amortize issue across batches. Wide still costs 4.17 ms extra CPU at 32 workers. This is synthetic.
CSVs are in /mnt/nvme/sn/bench/ownerbuild/{count,final}-{1,32}.csv. Use examples/floor/report.py DIR final count.
