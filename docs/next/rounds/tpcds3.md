# TPC-DS SF1, Parquet, eight workers

All 198 answers agree with the stored reader answers. Four CPU ratios
exceed 1.5 in the single pass, compared with the faster stored control.

Host | Query | / reader | / current | Cause
---|---:|---:|---:|---
DuckDB |82|2.28|2.44|Unapplied bitmap range proof
DuckDB |37|2.29|2.39|Unapplied bitmap range proof
DataFusion |2|2.21|0.82|Probe starts before the week filter
DataFusion |58|1.59|0.70|Probe starts before the date filter

## Inventory

Times in ms from binding each inventory scan, with tracing on.
DuckDB joins inventory to dates before items with Next. At bind the
61 dates already form a prefix range bitmap supporting interval lookup.
There is no separate IN list or item key filter for inventory. The item
filter reaches catalog or store sales later. The reader plan joins items
first. It takes 64 inflations on Q37 without needing page pruning.

Q37 worker 2 sees group zero at +0.79. Its footer says 2450815–2450829,
outside 2451576–2451636. The condition returns undecided. At +0.85 it
chooses quantity, requests 156,269 bytes at +1.19 and starts decoding
122,880 positions at +2.33. At +3.77 the date test has 46,887 candidates.
It requests 92 bytes at +3.81 and starts decoding codes at +4.40.
Across workers the 96 date requests span +3.81 to +24.58 and decodes
+4.06 to +24.71. Q82 spans +2.96 to +24.77 and +3.11 to +24.93.
Quantity goes first in 48 and 54 groups respectively in these traces.
Only five item pages are decoded in either case.

Each group has one date data page and a dictionary. The footer has
no column or offset indexes. File Bloom filters cannot test the opaque bitmap.
The best first operation is the resident range proof. It leaves groups
39–43 on Q37 and 45–49 on Q82 (2451690–2451750), then exact tests on
survivors. Next binds the registered scalar function's falsification
rule to the integer domain before pricing reads. Missing evidence or
a failed optional lookup leaves the rows undecided.
The instrumented scans decode five pages of each inventory column.
Total inflations are 63 on Q37 and 86 on Q82, against 331 and 358
in the diagnostic baseline and 64 and 87 for the reader.

## Nested joins in DataFusion 56

The key filter is empty at probe open. Q2's two inner builds each get
73,049 date rows at generation zero, against 371 from the reader. Each
sales join produces 2.15M rows against 448K and 432K. In Q58's catalog
branch the same race sends 1.43M rows to the semi-join against 7,740.
Which branches miss the filter varies with scheduling.

HashJoinExec opens both children before polling the build. Opening
CoalescePartitionsExec on a nested build starts tasks immediately,
even through a RepartitionExec. When a hash join publishes a dynamic
filter and its probe contains a coalesced Next scan with dynamic inputs,
OnDemand opens the probe on its first poll. The join already polls
the build first. No worker waits for a hint or assumes it will arrive.

## Paired checks

Ratios from `ab.py -w 8`, answers checked across each pair.

Host | Query | CPU | Wall | Reads | MB
---|---:|---:|---:|---:|---:
DuckDB |37|0.611|0.896|164–166 → 34|9.70–10.01 → 3.60
DuckDB |82|0.627|0.927|182–186 → 45|14.65–15.27 → 7.45
DataFusion |2|0.367|0.525|110 → 76|13.54 → 7.43
DataFusion |58|0.334|0.587|176 → 143|26.40 → 20.90

Control CPU ratios for T4, T9, T20 and C21 are 1.010, 0.977, 0.998
and 0.997 on DuckDB and 1.008, 0.996, 1.029 and 0.996 on DataFusion.
