# ClickBench at eight workers

37b0dffa. Vortex C2 parked an emit for 1M selected rows in a 2⁴⁰-address
file. Width 4 seeded a 4 TiB forecast, not a debit for an unopened file.
Live::full(0) denied peers even with one owner, no flights and ≤163 MB
drawn (1,909 gate observations). Each turn reserved up to 128 MiB.
Park/settle refunds unused credit, last drop refunds values. Neither resets
the forecast. Closes blend in 1/8 of a sample. Use the emit selection
instead (4 MB). Cursor ec81c75e lattice/device/mod.rs:385 prices page rows.

The first dictproof table says Parquet but bench/dictproof/cmpq.sh:5 and
the saved Callgrind commands use Vortex. Remeasured both. DataFusion
Parquet C20/21/22/27 first vs core reads 1161/1129, 2061/1932, 3144/3067,
2061/1497. All answers matched. The idle loss reproduces on Vortex.

Dictionary::finish billed encoded entries plus an uncompressed string
cache and 16 bytes per view. Only the first resolver can fill that cache.
Keyed proofs (lattice/learn.rs:266, condition/domain.rs:101) use separate
entry results. Keep the reserve at that resolver. Over Vortex C20 the
sum of cell charges above 100 KB fell from 3,493 to 1,531 MB. They live
through the last scope or bound input. Cursor lattice/cursor/pages.rs:94
discards the weight. It has a separate risk: device/mod.rs:381–386 sums
dictionary spans per starting page, even for shared inputs. Grants follow
the handoff and crossing pages (409–412, 566).
