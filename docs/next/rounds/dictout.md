# Dictionary output

A probe on dq10.vortex found 233 Referer dictionaries with 3,456,465 entries
for 10M rows. The reader kept all 233. After Referer <> '', Decoded::keep
executed the selection to Canonical, giving 8,682,923 flat strings.
Compacting each page's codes keeps all 233 and the same entry count.
Selections shorter than the dictionary expand. The same core serves Vortex,
Parquet, DuckDB and Arrow when the codec supplies dictionary arrays.

Both DuckDB paths already use one ConversionCache per scan, keyed by the
values allocation and the need for a null slot. The exporter combines codes
across pages with the same dictionary. A vector spanning different dictionaries
falls back to flat. No reader, plan shape or expression changes.

CB23 needs positions for the ten winners and a second, selected scan.
Batch.start cannot identify survivors. Prior Parquet reads were 688 vs 212 MB.
CB6 needs date min/max. The current partials accept only i64.

For projected columns that never went through compaction, reduce lazy slices
and filters before exporter dispatch. This lets Vortex expose dictionary codes
and other encoded arrays directly, including Arrow IPC's sliced dictionaries.
A regression checks the same DuckDB entry for sliced and filtered columns
with different code widths. Another checks page cuts, parking and row order.

Q28 at both 1 and 8 threads, counted separately before timing. The last two
columns count Vector::Dictionary slots and regexp_util::VerifyUTF8Result
calls (one immediately after RE2::Replace), including DuckDB's own work.

| Engine | Vectors | Slots | Regex calls |
| --- | ---: | ---: | ---: |
| Next before | 0 | 0 | 7,609,478 |
| Next after and shipped | 12,659 | 25,255,981 | 3,430,685 |

Ohm 1.100.0-18 release, LTO off, 16 units. One quiet.sh session (411 s),
node 1 cores 8–15,24–31. Mean seconds of two passes, totals sum CB0–42.
Shipped also uses the exporter change, so both binaries are shown.

| Vortex | Shipped before | Next before | Shipped after | Next after |
| --- | ---: | ---: | ---: | ---: |
| Q28 1T | 9.48 | 16.50 | 9.51 | 9.45 |
| All 1T | 27.03 | 33.86 | 26.36 | 26.41 |
| Q28 8T | 1.34 | 2.20 | 1.38 | 1.23 |
| All 8T | 4.67 | 5.66 | 4.98 | 4.90 |

Next 1T ms before/after, CB6 23/17, CB7 26/25, CB30 299/316, CB31 394/403.
No clear gain for CB7/30/31. DuckDB FSST and RLE decoding remain in the reader.
Rows matched DuckDB on all 43 queries in all three formats and TPC-H SF1 (22).
Passed scandal-next (11 ignored), DuckDB adapter, Arrow and Vortex tests,
2,000 Vortex files and 2,000 generated_cases seeds (6,250 executions).
Logs and counters under /mnt/nvme/sn/bench/duckqueries/dictout-* and dictout.c.
