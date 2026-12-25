# Reader API checks

All four findings reproduced on bf01a4cb. I ran the regressions before
changing the corresponding code.

* **2. Lance full-zip.** With offsets 0, 10000, 14000, 20000, 40000 the
  final child claimed one row. Its 20,000 bytes contained C and D and
  opening succeeded. The test forces refinement on a writer-generated
  page and replaces the index input. It checks the two payloads and the
  opening result, without relying on a particular scan policy. Refinement
  checks index order and coverage. Opening an indexed run now parses
  exactly its declared number of records and requires complete consumption,
  even if only part of the run is selected. This adds a framing pass over
  selected runs. It cannot authenticate an index or detect every possible
  substitution of valid records.
* **4. Optional continuation.** The parser returned More after filling
  its final Option and the binding layer accepted it. The test stops at
  that point to avoid the unbounded loop. Both cell and codec continuations
  now walk past the same fixed and optional prefixes as binding and reject
  a second trailing item before registration. Vec is the sole homogeneous
  collection. DuckDB overflow asks for a one-element batch.
* **7. Retained bytes.** A four-record Lance projection reread 40,000 bytes
  after the entire file arrived. A Parquet chunk crossing the start of the
  tail read 80,023 bytes instead of 14,914. A restarting parser needed 56
  bytes including output and read 72. All three regressions now pass.
  Plans explicitly identify bytes retained by a parsed footer because a
  host may supply an already-open plan. The scan indexes the ranges by
  object while the node is held. A request contained in one range borrows
  a slice. One crossing its start registers only the prefix, then joins
  it with the suffix for the callback. Earlier parser inputs are eligible
  on restart. A separate test initially read 80 instead of 48 bytes when a
  cell returned its sole byte input unchanged. The resolver now recognizes
  that alias by address and length and removes its registration on slot
  drop. It cannot infer the contents of arbitrary parsed structures.
  There is no cross-scan cache. Lance still handles its own
  offset table and schema during an external footer parse.
* **8. Array validation.** The two-row plan returned a successful scan
  when given three i64 values. Opening i32 as i64 also succeeded, and a
  codec for a non-nullable leaf could return a nullable array. Plan::array
  checks the complete length and dtype before any slicing. Parquet's
  fallback now uses it, removing the decoded variant and selection code.
  Arrow changes are limited to compiling with the new constructor.
  Ordinary codecs declare the type common to their run. Plan construction
  checks the declaration and decoding checks the actual array, preserving
  Arc identity across pages without changes to batch.rs.

## Size

Physical Rust lines including blanks and imports, under each src directory,
excluding src/tests. The core count includes the new 20-line inline option
regression. The new range handling accounts for 94 added lines in resolve,
two in reads and the retained byte declaration and constructor in plan.
The per-object lookup scans that object's held ranges. It matches a single
covering range or suffix, without joining arbitrary disjoint fragments.

| Source | Base | Now |
|---|---:|---:|
| Core | 6514 | 6631 |
| Parquet | 990 | 958 |
| Vortex | 420 | 389 |
| DuckDB | 721 | 724 |
| Lance | 928 | 923 |
| Arrow compile fixes | 350 | 351 |
| Toy (tests/sim/toy.rs) | 990 | 991 |

## Physical work

For Lance I compared the base file.rs and the new one in a temporary copy
of the compare test, taking exact byte counts. Both versions ran against
the same in-memory file for each writer version. Separate writes produced
different compressed sizes. All outputs matched the expected rows. Only
three of the 44 comparisons changed, all on the simulated remote link.
The temporary instrumentation is removed.

| Lance | Reads before | Bytes before | Reads after | Bytes after |
|---|---:|---:|---:|---:|
| 2.1 one row, vector | 8 | 20580608 | 8 | 20541601 |
| 2.2 one row, vector | 8 | 20580608 | 8 | 20541754 |
| 2.2 1 in 1000, body and vector | 23 | 30138803 | 23 | 30099949 |

The next table shows every change from the 21 Parquet and 15 Vortex
cases using compare with --engine new --workers 1 --io 0 --check.
Row counts and both row hashes matched for all 36. The counts include
opening the file. The .p cases use hits_paged.parquet. The adaptive link
estimate changes how many gaps get bridged on this shared machine, so
individual changes in request count can vary.

| Case | Reads before | Bytes before | Reads after | Bytes after |
|---|---:|---:|---:|---:|
| Parquet cb_user | 322 | 6777176 | 323 | 6777176 |
| Parquet cb_like | 21 | 17297468 | 21 | 16895481 |
| Parquet hits_like.p | 76 | 92724165 | 76 | 92579979 |
| Parquet hits_adv.p | 109 | 1963494 | 105 | 1963820 |
| Parquet hits_full.p | 102 | 122717703 | 102 | 122573517 |
| Vortex vx_full | 98 | 19653492 | 98 | 19635284 |
| Vortex vx_flag | 37 | 9166152 | 36 | 9166156 |
| Vortex vx_comment | 14 | 5297908 | 10 | 5279716 |
| Vortex cb_user | 160 | 33013236 | 167 | 33013208 |
| Vortex cb_full | 115 | 23758392 | 103 | 23758440 |
| Vortex one | 6 | 3012836 | 10 | 3012820 |
| Vortex cb_like | 195 | 69129856 | 202 | 69129828 |

I repeated the 36 comparisons with --trace and intersected physical reads
across waves. Five tail overlaps disappeared completely. Parquet cb_like
saved 401987 duplicate bytes, hits_like.p and hits_full.p saved 144186
each, and Vortex vx_full and vx_comment saved 18208 each. In total this
removed 726775 repeated bytes. The sixth overlap, 1266 bytes on Parquet
hits_counter.p at [143820806, 143822072), remained in both traces. It was
between reads 40 and 45, outside the retained tail of the 173692844-byte
file. The resolver does not keep old reads just because they arrived.

For all 36 traces, subtracting bytes_bridged and duplicate bytes from
total bytes gave the same count on both sides. Two cases changed only
in the repeat. Parquet hits_like went from 18 reads and 19976111 bytes to
17 and 19990577. Vortex cb_range went from 6 and 836572 to 7 and 836568.
Even the direction of a read-count change can vary. Vortex one took 8
reads and 3012828 bytes before and 7 and 3012832 after in the repeat.

## Verification

All builds use cargo +ohm, four jobs and profile ci. Ohm refused to share
custom-labels, so subsequent commands used -Zohm-defaults=no with both
trust settings unset. No timing conclusions.

* 96 core unit tests passed. The D23 test remains ignored.
* Eight target-scoped Loom models passed with the loom feature and
  --cfg loom. scripts/check-loom-log.sh accepted the log.
* The simulator, threaded oracle and naive interpreter each passed seeds
  0 through 4999 with profile.ci.package.scandal-next.opt-level=2.
  Final runs issued 497857, 491039 and 6730022 reads respectively.
  The simulator still observed rereads in 2015 cases and reparsing in
  458, the same counts reported in handles.md. This change only reuses
  held input ranges. The simulator reported no waste discrepancies.
* All five directory/address tests, the allocation test, eight simulator
  tests, four doctests, DuckDB (7), Lance (6), Vortex (6) and Parquet
  (9, including directory tests) passed. The six measurement studies
  remain ignored. The allocation test counted 10000 builds and 10000
  opens at one allocation each. Leaf stayed at 128 bytes.
* Arrow was compiled with --lib --no-run. I did not run its reader suite.
  The pre-existing unused Canonical import in scandal-vortex still warns.
