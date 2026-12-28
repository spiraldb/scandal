# First DuckDB scan of Parquet files

Merged mergefn at 044d0b771. Vortex T9 and C28 against read_vortex
took 1.15× and 0.98× CPU in one pair. On Parquet the cold cursor against
current Scandal took 1.17, 1.40, 1.38, 1.30, 1.46, 1.41 and 1.53×
for C36–38, C40–42 and C6 respectively.

The kernel refused perf record (paranoid 4). Instead, ten fresh processes
per arm at one worker sampled the instruction pointer with SIGPROF during
the query. Separate malloc/calloc/realloc and memcpy traces counted calls
by return address. The first file is already bound. Both readers parsed
93,555 further column chunks from 99 footers.

|Query|Cursor CPU samples|Current Scandal CPU samples|
|---|---|---|
|C41|Compact column 7.3%, field 2.8%, libc 23.9%, allocation/free 13.8%|read_row_group 6.0%, field 3.3%, libc 22.7%, allocation/free 10.8%|
|C6|Compact column 10.8%, field 5.2%, libc 30.5%, allocation/free 16.7%|read_row_group 10.6%, field 6.3%, libc 26.4%, allocation/free 16.9%|

* The by-value builder moved for every tag. Both cursor queries made
  2,787,876 copies of 424 bytes in Compact::column. Current Scandal's
  read_row_group made 93,555 that size. Reading the fields into locals
  before assembly cut total memcpy calls from 4.40M to 1.98M on C41
  and 3.94M to 1.52M on C6. CPU ratios to the merge were 0.92 and 0.84.
* Eager file zone recipes alone cost 20,790 allocations at Cell::bind.
  Constructing the same cells on demand preserves their identity. No
  results or metadata are cached across scans. Total allocation calls
  fell from 375,799 to 343,459 and 230,812 to 195,474. Current Scandal
  used 193,313 and 173,098. CPU ratios to the first repair were 0.95
  and 0.89.

Ohm release, ab.py -w 8 -r 3, MODES=scandal or cursor, duckdb_native_suites
parquet 8 0 on hits_* with one query per process. Direct final/merge CPU
was 0.886 and 0.813. Against current Scandal it was 1.248 and 1.294.
The wall ratios varied widely. Long C21 final/merge was 0.997 in one pair.
All five stored hashes matched. The remaining gap is open. C41 still
constructs 6,300 chunk plans and group zone recipes, and the footer
still materializes every column. Sharing just the footer handle and
avoiding a temporary decoder did not save measurable CPU.
