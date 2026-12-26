# The author API on a0012ee4

Keep parent counts, typed flags and checked lengths. Both readers got shorter
but needed more names. Try the guide with a second author before replacing the API.
The [crate guide](../../../crates/scandal-next-format/README.md) is the handoff.
Both format.rs modules share parsing and decoding with the default readers.

## Paired observations

| Same result on each side | Queries | Output rows | Reads | Bytes | Leaf opens |
|---|---:|---:|---:|---:|---:|
| Toy, including aggregates, limits and deletes | 15 | 410 | 38 | 6,809,441 | 61 |
| Cold Parquet directories, one file each | 100 | 35,983 | 729 | 6,015,213 | 5,089 |

Each pair asserts equal work. Toy compares ordered scalars. Parquet uses an
Arrow oracle. The 100 files include 16 without indexes and 229
mixed chunks. Equal work still includes 36,846 reread bytes on this sample.
The separate toy 1/37 replay reads 128,516 B of index and 352,066 B of pages
instead of the 1,184,254 B stream on the two faster links. Both choose the stream
on the slow link. Serial and two workers agree on those spans. The test with
poisoned headers forces 11-row pieces. The Parquet test checks that refinement
and zones name one offset cell and coded pages name the same entry column.

| Reader declarations | Code lines | Direct engine names | With format names |
|---|---:|---:|---:|
| Toy | 113 → 97 | 8 → 1 | 8 → 21 |
| Flat Parquet chunk | 237 → 185 | 16 → 2 | 16 → 25 |

Count nonblank noncomment implementation lines, excluding imports, tests,
shared parsing, types and value kernels. Count distinct Scandal engine names
used there, including boundary types, aliases once and qualified names. The
new modules import 20 and 23 names from the shim (including Cell). Control
toy counts span, indexed, stream, column, parse and file. Parquet counts chunk
construction, holds, whole, split, page, Codec, dictionary wiring, index,
refine, paged, column_chunk, bloom and page statistics wiring.

Seed 104 exposed a pricing bug. Each resident decoder argument displaced the
dictionary from the walk’s set of counted cells. It split a 382 B read into
65 B and 277 B. Slot::value_bytes now skips resident operands. Both readers
again do 147 reads, 30,952 B and 428 opens. Replay starts each query from
the same RNG state because read completions affect subsequent predicates.

## Where the table bent

* A Node waits for the parent count and type. Integer pairs codes or offsets
  with their physical type. Rust distinguishes Present from Deleted and table
  from field. Keep Exact at independent roots. Unknown works for a footer
  or entry array. Give list elements an exact extent.
* Keep parse(...).cell() for reuse. A Parse retains its typed operands until
  placement. Making every parse a cell would hide spans from coarse_bytes
  and break the direct shared-index test. Use .into() for heterogeneous routes.
  The engine allows one payload and one metadata alternative, or one row route.
* The current leaf adapter opens bytes. Shared holds one codec per cut class.
  A run reports the first piece path. A standalone metadata cell has no parent
  path. Keep clause-aware Bloom for Parquet because signed zero depends on
  comparison mode. Readers still estimate weights. The host binds numbered
  objects to immutable revisions and checks lengths and stale delivery.
* The audit checks both routes. Normal execution can still retire a failed
  index or ignore unusable evidence. Strict mode requires engine support.

## What can leave once the engine learns it

Estimated lines removed from control readers / engine before replacement code.

| Missing fact | Engine change | Lines |
|---|---|---:|
| Coverage | Index loans, retained suffixes and in-flight spans by revision and issue gaps. Drop trailer restarts and Retained plumbing. | 20 / 60 |
| Derived scope | Key declarations by creating callback and keep across cuts. Remove holding and manual declaration walks. | 12 / 30 |
| Visible guards | Bind mutually exclusive edges and a shared entry root across both routes. Replace likely hints and packed/refine dispatch. | 20 / 80 |
| CutCost cells | Observe already-open inputs without requesting work. Replace sliceable tests with legal cut costs for the owning worker. | 0 / 15 |
| Adjacent pieces | Group by decoder identity before slot allocation. Remove fixed run sizing. Existing codecs already fuse some runs. | 0 / 20 |

Ohm with defaults off for custom-labels. Seven toy tests, four contract tests,
eight doctests, Parquet differential with and without format-differential
(1,800 paired queries on 300 files and 150 directories) and 2,000 generated_cases
seeds (6,250 executions) passed.
I ran exact_reads separately with the hits_0 and lineitem inputs from exact.md. All 12 sets of
partials and physical counts matched. No timings or independent author trial.
