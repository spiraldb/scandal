# Nested scans at ten times the rows

Eight workers. Ten copies of the shapes tables, shifting identifiers together
so joins retain their multiplicity and point lookups still return ten rows.
DuckDB COPY writes 5.2 GiB across Parquet and Vortex. D/F mean DuckDB/DataFusion,
P/V mean Parquet/Vortex. Raw traces, samples and answer hashes are in bench/sweep.
All 60 host, format and query combinations agree with both controls.

## Where the time goes

Five alternating ab.py pairs. Each pair of ratios is CPU / wall. The left
comparison isolates the changes against 490885bad. The right compares with
a named control, R for the host reader and S for current Scandal.
The last column splits CPU ms at entry into fixed + per original table,
estimated from two observations at 1× and 10×. It includes file setup and
runtime initialization. The intercept is approximate, especially for short scans.

| Scan | Change | Control | Fixed + variable ms |
|---|---:|---:|---:|
| DV14 | .88 / .98 | R 1.06 / 1.01 | 27 + 26 |
| FV14 | .65 / .36 | S 1.17 / 1.56 | 10 + 43 |
| FV2 | .56 / .63 | S 1.69 / 1.24 | 36 + 27 |
| DP1 | .78 / .18 | R 1.32 / .95 | 15 + 7 |
| FP1 | .71 / .72 | R 1.16 / 1.02 | 27 + 7 |
| DP4 | .88 / .93 | R 1.67 / 1.48 | 28 + 14 |
| FP9 | .64 / .77 | S 1.47 / 1.16 | 84 + 114 |
| FP15 | .89 / .93 | S .98 / .91 | one 62 MB group at either size |

On DV14 the small file's two main reads overlap. The tail is the transfer
inside a request. At 10× one FV14 read took 142 ms for 205 MB. Sharing
the queue only among unoccupied readers still left 188 MB to the last one.
When several pulls are admitted or in flight, adjacent spans now join up
to their share of a trip, preserving each declared input. The largest traced
read is 11.6 MB. At 1× DuckDB makes 15 reads for 42 MB and runs at 1.05 CPU
and 1.12 wall against its reader. Short wall ratios vary widely, including
DP1 where individual pairs span .12 to 1.15.

The trade is more local requests. T1 on Parquet makes roughly 530 instead
of 110 in DuckDB and 430 instead of 133 in DataFusion for the same 52 MB.
CPU ratios on T1, C21 and C23 are 1.003, 1.013, .998 in DuckDB and .995,
.983, 1.001 in DataFusion. Remote request counts remain unchecked.

## What scales with the data

* Struct validity took 19/80 DP1 and 30/171 DP4 SIGPROF samples. A
  non-repeated leaf with zero nulls proves its ancestors present. DP1 reads
  41 extents, one per group. DP4 still spends 24/153 in integer grouping,
  17 in dictionary gathers and 15 in Snappy.
* FV2 needs the child's validity under both parent masks. Taking validity
  from encoded scalars avoids string decompression (13/43 samples at 1×).
  At 10×, 26/81 samples still append string views during assembly and 25
  unpack codes or gather patches. A scalar partial computed directly on
  intersected masks would bypass that assembly.
* Level decode took 49/142 FP9 and 10/30 FP15 samples at 1×. Fully defined
  lists use repetition starts as offsets. FP9 now spends 49/460 in levels
  and 219/460 in Snappy. Customer and quantity occupy 68.90 and 53.10 MB.
  The cheapest path for boundaries is position, another 22.24 MB.
  Reusing quantity requires a choice among equivalent sources of offsets
  and parent validity when the scan knows which fields it needs.

* On Vortex, bit counts and rank lookups take 318/881 samples on FV10
  and at least 39/132 on FV13. With no sibling inputs, limits or fallible
  tests, the scan leaves the element filter to expansion and skips the
  advance enumeration of surviving parents. Post-filters retain that pass.
  S10/S13 CPU ratios against 490885bad are .67/.61 in DataFusion and
  .69/.63 in DuckDB. Parquet S10 gives .76 in both. Both queries finish
  below 1.2 against both controls on both formats and hosts in the sweep.

## The 1.2 goal is open

At 10× the single pass flags 20 CPU and 18 wall ratios, 24 cases in all.
Pairing those 24 against the lower CPU control leaves nine CPU losses.
FV6 (1.73) and DV6 (1.65) return ten whole events from a single region
of the file. FV2 (1.69), DP4 (1.67), FP9 (1.47), FV12 (1.37), DP1 (1.32),
DV7 (1.28) and DV14 (1.25 against S) are the others.
Seven wall medians exceed 1.2. Only FV12 (1.74) and FV5 (1.34) stay above
it in every pair. DV15 ranges from .76 to 7.94 on two reads. FV14 gives
.99 and 1.56 in separate sets against S. Treat these short walls cautiously.

The next change for FP9 would add alternative sources to the list plan.
Estimate 100–200 lines plus tests to declare equivalent level paths, choose
a requested one per scan, and share its offsets and flags across fields.
The choice must preserve a single source across page cuts and avoid
opening every candidate. At most 22.24 MB is removable on this file.
