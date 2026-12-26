| Data | Query | 64 connections | 256 connections | Disk |
|---|---|---:|---:|---:|
| HP | Full 4 | 566 / 527 / 199 | 375 / 340 / 199 | 45 / 49 / 46 |
| HP | 1% | 500 / 441 / 177 | 440 / 366 / 177 | 73 / 96 / 51 |
| HP | 50% | 473 / 375 / 177 | 441 / 366 / 177 | 67 / 95 / 54 |
| HP | LIKE | 576 / 492 / 128 | 492 / 491 / 128 | 120 / 153 / 106 |
| HP | Sum | 453 / 362 / 98 | 367 / 303 / 98 | 55 / 54 / 35 |
| HP | Top 100 | 287 / 277 / 163 | 338 / 277 / 163 | 39 / 46 / 20.0 |
| HP | Count | 296 / 1599 / 60 | 296 / 1601 / 60 | 13.9 / 44 / 4.7 |
| HV | Full 4 | 389 / 384 / 167 | 315 / 296 / 167 | 34 / 35 / 31 |
| HV | 1% | 496 / 561 / 144 | 455 / 560 / 144 | 37 / 37 / 24 |
| HV | 50% | 441 / 561 / 144 | 470 / 561 / 144 | 38 / 37 / 24 |
| HV | LIKE | 385 / 869 / 90 | 383 / 829 / 90 | 69 / 52 / 34 |
| HV | Sum | 311 / 337 / 67 | 311 / 309 / 67 | 30 / 30 / 27 |
| HV | Top 100 | 218 / 186 / 138 | 220 / 246 / 138 | 23 / 46 / 21 |
| HV | Count | 96 / 703 / 60 | 97 / 702 / 60 | 5.7 / 18.8 / 2.1 |
| LP | Full 4 | 1462 / 1452 / 391 | 566 / 689 / 357 | 231 / 350 / 328 |
| LP | 1% | 192 / 100 / 60 | 159 / 100 / 60 | 6.9 / 5.5 / 3.5 |
| LP | 50% | 388 / 357 / 64 | 312 / 265 / 64 | 24 / 35 / 31 |
| LP | LIKE | 968 / 1425 / 312 | 532 / 771 / 397 | 134 / 288 / 233 |
| LP | Sum | 844 / 1514 / 305 | 439 / 611 / 295 | 175 / 243 / 237 |
| LP | Top 100 | 134 / 97 / 61 | 134 / 98 / 61 | 10.0 / 6.2 / 4.8 |
| LP | Count | 105 / 641 / 31 | 136 / 640 / 31 | 13.3 / 19.3 / 2.2 |
| LV | Full 4 | 619 / 396 / 160 | 423 / 437 / 160 | 69 / 70 / 65 |
| LV | 1% | 202 / 203 / 60 | 202 / 203 / 60 | 3.9 / 3.1 / 1.8 |
| LV | 50% | 202 / 203 / 67 | 202 / 203 / 67 | 9.3 / 10.1 / 4.9 |
| LV | LIKE | 484 / 707 / 88 | 435 / 709 / 88 | 53 / 57 / 48 |
| LV | Sum | 351 / 515 / 101 | 308 / 514 / 103 | 77 / 92 / 87 |
| LV | Top 100 | 202 / 290 / 76 | 269 / 291 / 116 | 5.4 / 24 / 6.0 |
| LV | Count | 236 / 800 / 31 | 204 / 801 / 31 | 12.0 / 10.2 / 1.0 |

Across 56 remote pairs, joined was over 5% faster in 19 and over 5% slower in 27. Cells give median **present / joined / joined optimistic bound** in ms. Compare only within a cell.
[All three pairs](remote-paired.csv) include CPU, first batch, reads, bytes, peak charge, parks and mean bytes in flight per wall-time tenth.
Each share below averages within-run fractions equally. States partition joined wall time, with tail-only taking precedence over metadata, then full, partial and empty. They can overlap CPU.

- **Partial queue — 39.0% at 64, 50.3% at 256.** HV LIKE at 64 averaged 9.7 connections. One file had 25 nonoverlapping GETs vs present’s five (median longest chain).
On file 2 in round one, present launched 12 data GETs within 9 ms. Joined stepped through successive segments. Investigate lattice guard and projection release together. Expose likely bytes earlier and keep decode gated.
LV Top 100 at 256 shows the cost of early work. Joined sent 66.9M candidates to the heap and read 113 MB vs 0.79M and 5.3 MB. Reprice pending advice as the bound tightens.
- **Metadata only — 22.6% / 23.4%.** Count showed one region open at parks and one GET at a time. The scalar aggregate check in `Lattice`’s `Concat` arm prevents the adjacent cut.
HP count at 64 spread trailer starts over 1,536 ms. All 20 files could share two rounds of footer reads. HP sum launched all trailers within 1 ms.
- **Full queue — 21.5% / 5.3%.** LP sum at 64 issued 2,665 GETs vs 1,260 at almost identical bytes. Of 1,240 adjacent pairs, zero overlapped in time.
The connection bound reaches 1,254 ms of 1,514. Check when lattice exposes adjacent ranges before raising join sizes. Starting with 30 ms and 2 GB/s lowered sum 6% and LIKE 11% in a [separate 64-slot LP replay](remote-controls.csv).
- **Tail only — 15.6% / 19.7%.** Every active GET was waiting through the extra 170 ms.
In the HP SearchPhrase control at 64, delaying just file zero’s trailer moved first output 107→275 ms and peak charge 152→344 MB. Completion was unchanged within 5% (461→463 ms).
At 60 ms an independent ordinary retry would save about 110 ms to first output, worth considering only for a blocking head with a spare slot. Repeating this store’s keyed delay saves nothing. No retry built.
- **Empty — 1.3% / 1.3%, 60% on disk.** LP disk full used 328 ms of process CPU per worker in 350 ms. Parking snapshots distinguish a full device, partial I/O, credit and other waits including peer work.
Park times sum over workers. Full and partial I/O require an empty ready queue. Other includes wake races. Flight deciles integrate active bytes over equal wall intervals.
At 256 LP LIKE reached 548 open regions at park (median). Peak joined charge across runs was 951 MB against 1 GiB. Charge excludes scratch, host and store. Present exposes no separate credit park.
With a full device, exploration pauses once the queue covers one flight at the measured drain rate or holds a replacement per slot, allowing at least one region per worker if credit permits. A cold 256-slot test opens 512 pages plus the suffix under 1 MiB.
Concurrent landings can inflate the fitted rate. Skip gaps when all pieces fit available slots and cap each gap by the sum of adjacent useful bytes. In the 64-slot HP SearchPhrase control, padding fell 811→0.17 MB and wall 1,190→608 ms.

The bound takes the maximum of process CPU/8, latency plus wanted bytes/bandwidth, longest footer depth × latency, and earliest footer depth plus one data round and payload transfer. Device CPU makes this approximate.
`same_reads_ns` also charges total connection time divided by slots and each file’s longest transfer after its footer. Bounds assume this plan’s useful bytes and omit tails. A file chain counts disjoint intervals. Some could overlap under another schedule.

H uses hits 0–19. L uses SF10 lineitem parts 00–15 and 00/05/10/15 again under distinct keys (74,986,247 rows, bounds 375000 and 30000000). P means Parquet and V means Vortex.
Full uses WatchID, CounterID, RegionID, UserID or orderkey, returnflag, linenumber, shipmode. HV with SearchPhrase instead of UserID (`remote-disk four`) failed twice on disk in Job::ready with an absent input scope after a cut. Planner unchanged.
Counts first. Full checked totals, others ordered values, merged states or Top 100 keys. Eight workers, two Tokio threads, cold footers, default links (joined starts at zero, present at local disk). Joined uses Remote, present the same in-memory store.
GETs use 30 ms with a deterministic 1% at 200 ms, 100 MB/s each and 2 GB/s total. Disk uses 64 slots, 100 µs and 7 GB/s. A 64 KiB LP count GET took 191 µs including wakes (joined, first disk pair median).
9fbc1e23, Ohm 1.100.0-18 defaults and LTO off, 16 units, glibc trim thresholds raised. lattice LIST remote-64/256/disk with feature remote. Three alternating quiet.sh pairs per cell. Timings precede moving charge allocation outside the bank lock.
