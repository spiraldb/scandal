# List planner repair

The starting inventory is the 55 concepts in [lattice](lattice.md). The
review found that a visibility probe could end before the first selected row
while the ordinary probe covered the whole batch. The winner now visits its
own rows. A concat accounts for every selected position before returning any
result, including a single run. An initial adjacency check split one sparse
decode into four. Selected cardinality is the invariant. Summing ranks
across the actual children allows holes with no selected rows.

The unused element density choice is gone. The test that stores list
inputs by number owns that numbering.

A delete node carries only the flag plan. Scan's Visit still asks for
a set. Its conversion is marked in ColumnPlan::delete_set and runs only
on that executor. The 128-page limit case now constructs zero pages
and visits one, previously 128 and one. The oracle reads the flags.

Joined is gone. Arrow and DuckDB supply only their existing separate
plans. Scan's leaf walk uses the whole-column cell for a nonstruct
wrapper. That cell also serves dictionary entries. A masked entry
now passes the SQL IN check with unknown and true.

The value edge below validity keeps its path. Field demands pass through
chunks and use the original validity edge at each level. Direct probes bind
a Child::Validity expression for placement and lowering. A dictionary with
non-null entries can supply this input from its codes (zero bytes instead of
5,000). UNNEST reconstructs the partial root from its bound Input. All
20,000 Arrow comparisons and both file checks passed. The review ran
with N=4096. The fresh ranges were 4096..8096, 8096..12096,
12096..16096 and 16096..20000. Each of the eight modes had zero
failures.

An unfinished element predicate needs a cursor. Neither a decoded slot
nor a parent selection records which page is next after a witness.
Walk keeps the sparse Placed tree, element Rows, offers and bound
conditions by mapping slot and test. The 8, 16 and 32 page cases now
describe one child for the first hit and 8, 16 and 32 for a miss.
They used to describe 16, 32 and 64 or 72, 272 and 1,056. Codec counts
remain two for a first hit and N + 1 for a miss. Offsets feed one
mapping for both length and values. A view length alone needs only sizes.

For UNNEST x > 4 projecting y and id, including LIMIT 1, reads / bytes /
codec calls are 4 / 128 / 5 instead of 5 / 160 / 6. Element-only output
stays at 3 / 96 / 4. The parent indices come from the filtered occurrence
mapping. A post-filter runs before the cap.

Resident sets must prune before Scan visits any field. Creating a new
conversion for the Flags leaf made a ready set look pending. The marked
Scan consumer now uses that leaf's own input directly.

Preserving null and empty lists uses the same occurrence prefix. A
masked ancestor contributes a synthetic null if the policy admits it.
The element walk keeps its placement when the projection needs another
description. The struct test now rejects any request for the sibling,
and a dictionary fixture rejects opening the non-null entries.

The before and after inventory is **55 to 56** on the lattice count.
The new internal Walk is the resumable element predicate. Joined and
the stored delete recipe were implementation details outside that
inventory. There is no new plan shape, evidence kind or scheduling choice.

With Ohm 1.100.0-18, both trust options unset and Ohm defaults disabled,
the planner library passed 516 tests with one existing ignore. The
two interpreter modes passed 20,000 cases each. Parquet and Vortex
passed 2,000 randomized list queries each (40 files times 50). Parquet
also passed its 400-file list test (2,000 queries), 19 differential,
10 levels and 9 nested tests. Differential and levels each have one
ignore. The generated execution test passed 2,000 cases. No timings. Arrow IPC's list
test still fails at open. Its separate dictionary depth test traverses
the refinement, checked entries, array and headers without invoking
the planner. It measures depth 3 with an expected maximum of 2. Both
failures are in IPC code outside this repair. Arrow's 2,000-case read
differential, lattice and seam checks passed. DuckDB's differential
and seam checks passed using /tmp/duckdb-cli/duckdb after the first
seam run could not find the CLI on PATH.

All 12 list kernel tests passed. The differential now compares masked
views under an occurrence limit against iteration over the original
lists. The simulator's naive reader matched in 48 cases. A separate
dictionary rewrite at the standalone split boundary broke two recipe
checks by changing the codes input expected by the gather. The
planner consumes the bound flag demand before gathering. Removing the
duplicate rewrite restored both tests.

No Lance work, IPC list support, nested Parquet reader changes, workspace
build, formatting, clippy, Loom or benchmark suite. The whole-array
UNNEST fallback still pays for that physical array. The Parquet file
check still reads the full 219,115 list bytes for the last list.
List sum still evaluates over gathered lists. Length and quantifiers
consume the mapping directly.
