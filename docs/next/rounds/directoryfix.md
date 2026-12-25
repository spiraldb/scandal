# Directory review follow-up

Regression tests cover candidate counts, exact weights, unknown directory sizes,
catalog parity and prefix memory. The Parquet example check uses an empty listing
and 40 symlinks to ClickBench hits_0.parquet with a 24-descriptor limit.
Field deletes are separate work under D27.

## Failures before fixes

- Ledger expected shares for sparse tree and column candidates were 0.34314 and 0.31818, expected 0.26471 and 0.27184. A directory changed the prior from 0.25 to 0.99929. Exact observations of 4M undecided and 1M excluded yielded 0.49988 instead of 0.20001.
- LIMIT 1 over 100,000 files reported 15,008 bytes, below the 800,000 bytes of row ends alone. Over 1,000 files all 1,000 footer cells were built.
- Two files decoded 20 matches without the catalog and 10 with it.
- Before the Parquet example change, an empty listing panicked indexing footer zero. With 40 ClickBench links followed by a Unix socket named last.parquet, the first ordered query failed before output with OS error 24 under ulimit -n 24 and OS error 6 with normal limits.

## Checks

The four ledger tests, ordered failure suppression, simulated ordered LIMIT and one read per footer passed. Tree concats may hold unopened children and cannot certify a dense row count without visiting them, so the ledger trains on structs and columns. Plans with resident footer cells can still use Directory::plan. Directory::lazy constructs private cells through Children.

For 100,000 files the eager full scan peaked at 25,186,340 bytes, the lazy one at 1,273,996. Ordered LIMIT 1 went from 22,415,424 to 816,104 bytes and built three cells. Full phase breakdown in [directory.md](directory.md#100000-files). With statistics the construction peak fell from 52,802,208 to 31,202,264. Catalog and independent decoding both give ten matches in two files.

Both oracles passed seeds 0 through 9,999. Duplicate metadata parses were reported in 2,404 simulated and 2,516 threaded cases. The simulator counted repeated bytes in 4,143 cases, the threaded host in zero. No baseline comparison for these counters. The 2,000 generated cases passed all 6,250 executions.
The example now reports an empty listing explicitly. In both descriptor tests the first ordered LIMIT 10 returned ten rows from one file with one footer and two reads (651,063 bytes), excluding schema discovery. The host still stats each path and assumes files remain unchanged. The check stopped after that query. All three Parquet differential tests passed, including 150 directories and 187 limited queries.

Ohm refused to share custom-labels even after unsetting both trust options. The format and generated tests used `cargo +ohm -Zohm-defaults=no` with the ci profile. Core checks used Ohm release with LTO off and 16 codegen units. No full workspace suite, Loom, lookahead study or wall-time comparison.

Both existing Vortex differential tests passed, including 300 files. There was no Vortex directory test in this checkout. The added three-file test passed with the first file excluded and the ordered limit spanning the next two files.
