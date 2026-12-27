# Shared file reader

The merge at 8ecb3c70e includes d4f66f94e. [File API](files.md).

Each bind owns a version per ordinal. Racing opens compare with the winning
observation. Each reader holds one file across consecutive reads. Switching
file or bind releases it before opening the next. A short inline read travels
with the descriptor to a DataFusion blocking worker. An object store returns
its observation with the conditional GET. Only a DuckDB execution can hand
its exclusive handles between workers. Discovery has a footer to come and
other reads consult the pending spans. The old scanner alone uses its LRU.

On Unix DuckDB supplies the open handle and its device and inode. The
initial path stat must agree. One stat after each range checks the same
identity, length, mtime and ctime before publication. DataFusion checks
the descriptor after a range and checks the path at execution boundaries.
Neither can detect changes a filesystem hides from all these observations.

Linux release builds with Ohm, LTO off, 16 codegen units. Alternating
runs under quiet.sh on node 1. Times below in ms, CPU/wall. Cold means
POSIX_FADV_DONTNEED on private inputs before each run. It is a hint.

## DataFusion

The harden6 selective Parquet and wide Vortex scans. Four warm rounds.
The earlier columns use 9252eae4a and the inline attempt plus pull loop
from harden10. The last column includes the joined15 changes.

|Scan, partitions|9252|harden10|Shared|
|---|---:|---:|---:|
|P 1|537/526|551/537|544/522|
|P 8|883/254|899/254|914/256|
|P 16|1066/251|1109/254|1086/254|
|V 1|232/217|238/225|241/224|
|V 8|349/88|353/87|372/90|
|V 16|393/85|407/89|441/84|

The V16 increase predates the reader change. Five alternating rounds
at load 18–19 held the merged engine fixed. At V8 the previous adapter
took 364/87 versus 364/84 shared. At V16 it took 435/78 versus 430/78
shared. The pre-merge build in those rounds took 362/93 and 406/85.
This comparison does not isolate which merged change raised CPU.

Cold, harden10 to shared at 1, 8 and 16 respectively. P went from
811/640, 1319/305, 1365/287 to 756/606, 1262/294, 1358/282.
V went from 383/199, 450/108, 480/114 to 349/227, 452/108, 537/105.

## DuckDB

SF1 on eight workers, three warm rounds. To hold the engine fixed, the
first column reinstates 9252's pinned-handle behaviour by undoing e28c5f2ce
in the adapter on the merged branch. The second uses the merged adapter.
Separate T6 strace counts on lineitem, including setup, show 261 to 14
opens on Parquet (247 to 266 preads) and 62 to 14 on Vortex (48 both).

|Query|Pinned|Reopen|Shared|Cold pinned|Cold reopen|Cold shared|
|---|---:|---:|---:|---:|---:|---:|
|V T3|204/50|197/52|208/52|281/73|232/70|249/70|
|V T6|91/22|96/22|99/23|115/30|112/29|126/33|
|V T22|145/40|155/40|147/39|150/44|156/44|164/51|
|P T3|499/96|553/103|514/97|547/148|553/141|543/116|
|P T6|283/47|311/50|267/46|372/69|333/67|343/66|
|P T22|182/59|189/59|191/58|195/62|208/63|203/65|

V T6 still cost more CPU than pinned. It ranged from 90 to 107 ms
pinned and 98 to 113 ms shared. The trace establishes fewer opens,
but these samples do not establish an across-the-board speedup.

DuckDB httpfs with external caching off, 8 workers, 30 ms per request
on loopback, sum(i % 11) over 100 Parquet files of 41,012 bytes each.
Two reversed pairs. Both made 100 HEAD and 100 GET requests, took
1.42 s and closed every handle. Peak open handles went from 99 to 8.

A second HTTP fixture put an unused string column between the projected
integers and footer (431 KiB per file). At load 19 both made 100 HEAD
and 200 GET requests in 0.92 s. Peak handles fell from 100 to 11–12.
The two fixture runs were in separate sessions.

Warm and cold scans matched answer hashes within each comparison.
Main local runs had one-minute load around 30–36. A single cold observation
cannot separate link adaptation, page residency and scheduling effects.

Targeted tests passed. Both hosts covered 3,000 files, edits, replacement,
truncation and interruption. DuckDB also covered 10,000 names at bind
(peak one handle) and DataFusion two scans on one blocking thread.
The bind tests passed and generated_cases_on_workers ran 2,000 cases.
No full suites or clippy. Net change including tests was −39 Rust lines.
