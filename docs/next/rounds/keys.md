# Ordered lookup

Each condition snapshot sorts its non-null keys once. Interval proofs search
that order and keep the overlapping slice for child intervals. Each conjunct
remembers which tables it has answered. An arriving table adds one proof.
Changing a live bound leaves the other conjuncts alone.

DataFusion sends literal IN lists, including snapshots of live lists. Its
opaque hash join filter retains the host table. DuckDB supplies IN and NOT IN
expressions, table filters and dynamic comparisons. Both adapters sort packed
integers before building the literal. The index clause and exact hash are lazy.

Parquet sorting columns describe one row group and stop at a missing prefix.
An exact Vortex sorted statistic describes a file column. The DuckDB metadata
we read has no physical order declaration. Without one the scan checks the
decoded run. Trusted order allows galloping past zone ends. Integer and byte
runs merge or gallop using measured worker cost. On encoded integers, time
ordinary membership too if expanding the list fits in a decoded page.
Dictionaries, incompatible orders and unsupported types keep ordinary membership.

## Measurements

Ohm 1.100.0-18, defaults and LTO off, 16 codegen units. Three alternating
rounds under quiet.sh. All 588 runs checked IDs at K = 32, 1024, 32768 and
1M, all present or half missing, local and simulated. See
`/mnt/nvme/sn/bench/keys/matrix.csv`. At 1M, ten proofs fell from 1,366
to 0.068 CPU ms. Building and binding took 345 ms before, 303 with scalar
inputs now and 65 with packed integers.

Local medians with half missing. Each cell gives CPU ms / reads / MB.
Positions exclude index cost. Text uses 1,024 uniform 64-byte keys.

| File and keys | Scan | Old sorted probe | Positions |
|---|---:|---:|---:|
| Parquet 1M clustered | 120/8/5.8 | 238/158/10.5 | 16/3/4.6 |
| Parquet 1M uniform | 377/23/59.6 | 508/1060/95.0 | 132/11/47.3 |
| Vortex 1M clustered | 105/37/5.3 | 84/14/5.2 | 15/3/5.2 |
| Vortex 1M uniform | 161/78/42.0 | 154/120/42.0 | 136/21/41.9 |
| Parquet text | 952/46/108 | 595/1126/106 | — |
| Vortex text | 381/333/217 | 433/677/217 | — |

At 32 clustered keys Vortex still submitted 10.49M sequence rows to the
decoder (4.4 vs 1.7 CPU ms). Letting the ordinary expression compete saved
materialization on most pages (15.2 to 4.3 ms in a separate paired run).
No search inside compressed blocks.

The eight-worker premerge list (T1/6/9/18 at SF1, C2/13/20/23/24)
matched all 36 answers on DataFusion and DuckDB, Parquet and Vortex,
against f6e819eff. Only DuckDB Parquet T18 exceeded 5% more CPU (+14.4%).
Five alternating rounds starting in the opposite order gave +2.6%
(897 to 920 CPU ms, 311 to 315 reads, 43.49 to 43.42 MB).

Scan (2,000 generated cases), core, list, formats and both host suites
passed. DuckDB's held-read test failed once, then passed alone and in the
full rerun. Formatting passed. Clippy on `scandal` still rejects six
existing unwraps in `kernel/group_by/{chunks,fused}.rs`.

## After merging cfdf6253d

Conflicts were confined to scheduler/plan.rs (one cursor per conjunct),
evidence.rs (drop the second incremental union) and file.rs (retain the
cursor when output credit delays a partial). No picker, split or ledger
policy changed.

The original DuckDB held-read test failed twice in 300 isolated runs under
load (788,736 and zero rows). In an instrumented replay of d58a7f51d the
first data request joined bytes [4, 6422664), including the held fourth
group. Two HTTP requests waited inside it. No data read completed before
release, and Memory::take never took the slow path. The test assumes half
the rows can land independently. To test that, hold a separate file and
observe independent completions before requiring their output.

At 32 clustered keys the merged scan already submitted 139,280 rows across
all columns. That counter includes returning encoded arrays. Sequence IN
and NOT IN now compute positions from base and step without materializing
values. Vortex local, half missing, three paired rounds against 9f8ef28ba
gave 3.43 to 3.56 CPU ms at 32 clustered and 174 to 119 at 1M uniform.

## Held read and remaining lookup costs

The held-read test now uses two URLs and observes a blocked request
while at least one file's worth of rows arrives. It passed once through
Cargo and 24 times on one busy core.

CPU sampling on the same checked IDs put 38% of Parquet scan time in
Zstd sequences and Huffman decoding versus 58% for the sorted probe.
The scan also built 16-byte views, rewrote their buffer indices when
flattening and checked order. Ten calls covered 10,361,856 key rows
plus 512 IDs. The scan made 10.36M order comparisons and 1.07M search
comparisons including a merge trial. Replaying the probe's gallop on
the PLAIN page spans gives about 27k comparisons for 10.21M rows
(694 MB uncompressed). It stores four-byte offsets and assumes order.

Keep views in place. Only the ten dictionary chunks (154,210 rows)
need ordinary membership. Strictly increasing eight-byte prefixes
prove order while decoding the rest. Short or tied prefixes leave
order unknown. UTF-8 and lengths are still checked.

Vortex spent 24% of samples expanding integer literals and 14% making
the ordered set. The probe spent 44% on key runs. Reuse the packed
buffer and skip a second null scan and recursive validation of native
integers. Eight sequence chunks need no expanded values. Two edge
runs (90,112 rows) used 228,759 search comparisons. The old probe reports
62 zones with no decoded-byte or comparison counter.

Three alternating rounds, half missing. Median CPU ms / reads.
The simulated link has 30 ms latency and 1 GB/s bandwidth.

| Case | Before | After | Probe |
|---|---:|---:|---:|
| Vortex clustered 1M | 97/6 | 80/6 | 88/14 |
| Vortex clustered 1M simulated | 97/6 | 93/6 | 95/6 |
| Parquet text | 981/46 | 797/46 | 600/1126 |
| Parquet text simulated | 1091/42 | 928/42 | 653/95 |

The probe joins reads on the simulated link too. The remaining text
gap is not explained by request count. PLAIN view construction still
takes 25% of samples and UTF-8 validation another 4%. Avoiding those
views would need a way to consume the page's length-prefixed bytes
directly in the scan. No read policy changed.

All 34 local cells matched IDs. Five pinned repeats of cells over 5%
slower left just Parquet 32 clustered at +9–10% (about 0.15 ms).
Prefaulting executable pages reduced that to 4–5%. Reads and bytes
were unchanged. Raw pairs in sn/bench/keys/{checked,pin,warm}.out.
