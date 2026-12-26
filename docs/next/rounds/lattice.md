# Planner on sn-facts

[Design and owner table](../planner.md). Narrow 2115b41e conflicts resolved, merge uncommitted.
14 local names replace 15. Lattice, Facts, Goal, Candidate, Map, Group, Column, Aggregate,
Reduction, Place, Id, Address, Slots and Layout. With shared names the count fell from 65 to 60.
As before, enum variants and representations of rows count together. Query/data 14, physical 15,
decisions/output 6 (Ledger, Link, Standings, partial, grouping, accumulator), execution 11, local 14.
The last three groups give 31 working names. Planner implementation grew from 1,920 to 2,375 lines.

The four review cases run by default. 105 focused tests passed. All 20,000 mixed seeds and the same seeds with PAGES=1 passed.
All next crates tested with Ohm 1.100.0-18, defaults off, ci. DuckDB needed DUCKDB_BIN=/tmp/duckdb-cli/duckdb.
SCANDAL_CASE_COUNT=2000 generated_cases passed 6,250 executions. No Loom or separate host adapter workspace.
The [24 whole-file replays](lattice-paired.csv) matched values or partials. Bytes equal the lattice review at 104a3a49 on every query.
HV sum retained 263,472 bytes, dropping from 123 emits, 252 decodes, 123 evaluations to 2, 8, 0.
LP sum made 26 zone tables instead of 198. HP sum kept its seven saved reads.

Thread CPU change in percent against the present engine. Positive means slower. Ohm release, LTO off,
16 codegen units, counters off after counts. Three alternating pairs after warmup in one quiet.sh session.
H is hits_0, L is SF1 lineitem, P is Parquet, V is Vortex. Range predicates select 1% and 50%.

| File | Full | 1% | 50% | LIKE | Count | Grouped sum |
|---|---:|---:|---:|---:|---:|---:|
| HP | −12.0 | +9.3 | +9.0 | +7.3 | −65.2 | −42.4 |
| HV | −7.6 | +17.8 | +11.2 | −9.3 | −55.8 | +4.2 |
| LP | −0.6 | +9.1 | +1.4 | +5.5 | −90.6 | +7.3 |
| LV | +6.3 | +9.4 | +5.3 | +5.1 | −92.6 | +42.3 |

13 queries exceeded +5%. HP ranges use 18 Eval slots across nine regions. HP LIKE uses 27 and runs 129 recipes versus 109.
HV ranges split four reads into 12 and run 25 recipes versus 17. LP 1% takes four reads versus two.
LP LIKE and sum use 196 reads instead of 102 and 98. LV 50% uses 14 instead of ten.
LV full issues 617 reads versus 429, since the serial seam splits spans at gaps. LV 1% runs nine recipes versus eight.
LV LIKE evaluates 12,002,437 positions including intermediate arrays. On LV 1% and LIKE bytes match the present engine.
A separate capture measured 1.31 and 5.29 ms median frontier CPU there, including binding. Attribution is approximate.
LV sum reads 37 ranges versus 25 and allocates GroupScratch for each of 23 emits. The present engine
[retains scratch across batches](narrow.md). The planner also decodes 18,003,645 positions for 6,001,215 rows.
The seam must lend worker scratch through Scope::run to Recipes::run, including in serial Stepped.
The current checkout has struct validity. [Wrapper integration](../planner-validity.patch) is a separate patch
for sn-seam 96de286f. All 108 focused tests passed in an isolated copy. Upstream reader and core edits stay separate.
Plan::deletes builds a whole-column cell before the planner sees flags. Discovery counts exclude that constructor.
