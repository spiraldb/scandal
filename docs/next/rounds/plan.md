# D50 plan and query binding

Compared with 7a9d7ce3. Physical Rust lines, then reachable explicit `pub` items.
Count fields (including inline ones), methods and reexports (one per use), including counters.
Exclude members of private types, sealed internals, implicit trait items and enum variants.

| Scope | Lines before | Lines after | Public before | Public after |
| --- | ---: | ---: | ---: | ---: |
| plan and inputs | 715 | 772 | 72 | 70 |
| core public modules | 3,578 | 3,611 | 206 | 193 |
| core src outside tests/ | 7,685 | 7,765 | | |
| sibling crates' src outside tests/ | 6,627 | 6,620 | | |
| all scandal-next* including tests and examples | 28,120 | 28,284 | | |

Before fixes, `--lib edge_` failed all four new tests.
Missing resident field panicked indexing [] at 0. A projected one-row empty struct was accepted under two rows.
Descending ends [2,1] returned one row. A three-row zone table pruned both rows of a two-row leaf.
After sealing, `edge_struct_in_place_of_an_integer` failed on the diagnostic.
A struct claiming i64 failed only at the synthetic validity leaf, naming an ordinal instead of field a.
All five now pass. Malformed optional zones are ignored. Different internal cuts remain legal.

Plan checks children against their parent on descent and reports the edge and format constructor site.
Only unopened row nodes can shrink. Leaf types come from codecs. Concat checks ordering once.
DataFusion still checks all file schemas at open, including empty files that no scan visits.
BoundQuery interns paths and types and assigns physical columns once at open.
Projection, predicates and dictionary trials use the same reconstruction. Advice updates use bound fields.
A scalar check of overlapping projections, filter and advice passed at every null depth with and without a dictionary.

Ohm ci profile. All 271 enabled scandal-next* tests passed including doctests, after reruns.
Both default oracles timed out during a freeze and passed after thaw. All seven DuckDB tests passed
after setting DUCKDB_BIN=/tmp/duckdb-cli/duckdb (missing from PATH). The 2,000-seed generated_cases gate passed.
Both sim oracles passed seeds 0–4,999 each (single-threaded and threaded).
Paired study used --engine new --workers 1 --io 0 --check with New::now fixed at zero in both binaries only.
All 21 cases matched per case on row count, output hash, reads and bytes.
Totals were 33,395,905 rows, 1,600 reads and 582,658,361 bytes. No timings.

Separately ran both ignored core tests. Both still fail for the documented reasons, outside this change.
a_chunk_that_describes_itself read 160,000 output bytes before filtering, expected zero.
finished_empty_projections_bound_lookahead built 512 groups behind a blocked head, expected fewer than 32.
Did not run ignored reporting studies, Loom, formatting or clippy.
