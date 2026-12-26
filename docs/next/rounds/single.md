# One worker on Parquet

## Prediction before measuring

I expect the same decompressor and physical code decoders at equal page
coverage, and one LIKE on the entries per dictionary on lineitem. I suspect
the cost between decoding and using codes, especially validation or expansion
of a grouped argument, exceeds the difference in the kernels themselves.
I expect three partial rows per full mixed group, fewer where the flags
are constant. I expect hits to spend proportionally more in string matching,
and the sorted half filter to spend almost nothing in the actual comparison.
I expect planning to exceed 60,000 instructions per group on both dictionary
queries. I will compare inclusive calls under a zero-clock scan, excluding
file setup and the result oracle, before deciding which work to delete.

## First trace and next prediction

I predicted expansion or a different grouped kernel. Both engines actually
call try_eval_dict_key_group_by and sum_dict 49 times, with identical self
counts for each. The extra sum instructions are outside those loops. I will
keep the kernel and change how it gets its arguments.

I predicted that LIKE would run once per table. It does on hits. The planner
then copies the evaluated bitmap into a vector of booleans and back, and
computes a rank index even when no immediate child can supply a cut. I
expect borrowing the mask and postponing rank selection to reduce planner
instructions on both LIKE queries, with unchanged keys and code calls.
For grouped output I expect binding the argument recipe and key ordinals
once, and submitting independent descriptions together, to cut repeated
pricing and output construction.

The serial engine spends 3.62 million instructions on lineitem LIKE and
404 thousand on hits walking selections to hash them. Work, declaration
and range already distinguish unrelated requests. I predict cardinality
and bounds suffice for the hash bucket, with full set equality resolving
ties. The cost of equal-size selections with the same endpoints is the
risk. The common case should lose both the walk and the digest allocation.

## Allocation prediction

Binding grouped inputs once and releasing the direct fields together reduced
sum planner work from 18.70 to 11.49 million instructions. All 49 batches
still have three partial rows in each engine. In the second trace the two
engines copy the same amount in the u32 code decoder. Extra memcpy calls
come from growing planner vectors, moving candidates and counters. I expect
reserving space for the known run, avoiding the intermediate input vector
and discarding unpriceable offers before copying them to lower allocation
and planner counts, without changing the selected work.

## Arrival order

I predicted unchanged codec calls at eight workers. Sum actually took
4,634 versus 2,930. Serial delivered both descriptions together and
missed the case where one arrived early. Early release walked each leaf
separately. A fully covered run of fresh leaves needs the same decode
address on either arrival order. I expect 2,930 calls again.

## Result

The one-worker comparison does **not** reproduce the CPU gap on the value
kernels. Even before the changes only sum used more instructions overall
(+2.8%). Afterward the largest excess overall is +1.49% on sum. The
per-group target still fails on allocation, memcpy, small dictionary
construction and sum assembly. All four exceed 60k planner instructions
per region. At eight workers only sum is within the noise in the final
pairs. These measurements do not identify a contention cost.

### Same file, one worker

I used the first 49 complete row groups of SF30 lineitem (6,021,120 rows)
and all of ClickBench hits_0.parquet. The prefix preserves the encoded
data through group 49 and the index block. Its compact Thrift footer
retains the schema and first 49 group records, rebases the index offsets
and updates the row and group counts. Both sides opened the same bytes.
The harness scales the order key threshold with the file size.

Both revisions used the Ohm release build of the scandal-next-vortex
example lattice (LTO off, 16 codegen units, no join-counts). Before is
f0b44451 (code of 855658f7), after is 9ba61bbd. File open, reading the
file into memory, footer load and the output oracle are outside measure.
The present worker steps with a zero clock and a budget of 64. Serial uses
the same constant clock. Both slice the resident buffer. For each case
I ran counts for equality and physical work, then separate processes with

```
valgrind --tool=callgrind --collect-atstart=no '--toggle-collect=*lattice*measure*' --separate-callers=5 ./lattice FILE present CASE
valgrind --tool=callgrind --collect-atstart=no '--toggle-collect=*lattice*measure*' --separate-callers=5 ./lattice FILE serial CASE
```

Counts were stable across revisions. Each pair below is present / new.
Reads differ on lineitem. Serial requests uncovered extents separately,
while the present scan joins reads. The 50% case also avoids five pages.
This is equal input and equal codec counts, with different read schedules.

| Case | Answer | Regions visited by Serial | Reads | Bytes | Recipes | Codec calls | Compressed pages |
|---|---:|---:|---:|---:|---:|---:|---:|
| LIKE | 1,720,620 rows | 49 | 111 / 202 | 3,383,922 / 3,383,526 | 1,141 / 1,138 | 98 / 98 | 686 / 686 |
| sum | 3 keys | 49 | 98 / 204 | 2,173,951 / 2,174,535 | 1,029 / 1,043 | 98 / 98 | 686 / 686 |
| half | 2,999,666 rows | 26 | 27 / 54 | 763,579 / 619,029 | 286 / 285 | 26 / 26 | 179 / 174 |
| hits LIKE | 2,792 rows | 9 | 18 / 18 | 1,193,119 / 1,193,119 | 100 / 101 | 18 / 18 | 27 / 27 |

### How to read the instruction tables

Callgrind Ir, in thousands except the last row. Gap is new relative to
present in the after build. Total sums self costs once. The remaining
function costs are inclusive and **overlap**. In particular, decompression
is inside opening, and allocation and copying occur throughout.

| Row | Functions counted |
|---|---|
| Read | Shared::issue + Read::complete, or Stepped::request + Extents::settle. This measures request and completion work on resident bytes. |
| Open pages | Pages::open_erased and CellInner::parse_in for plan descriptions and Page |
| Decompress | FastPageDecompressor::decode_parsed_page including Zstd on lineitem and Snappy on hits |
| Decode, check codes | decode_erased for codes and plain values, then checked_codes separately |
| Entries | CellInner::parse_in for Dictionary including decode_eager_values |
| Expression | execute_like or compare_primitive including evidence comparisons |
| Filter and gather | eval_codes_mask, Dict::execute and RowSet::try_intersect_by_rank |
| Group and sum | adaptive::eval_grouped_partials including partial construction |
| Assemble | Dictionary::select, direct StructArray::try_new edges from Value::build, pack and grouped emit, plus direct execute_projected_array calls from Batch::run and pack |
| Planner | Explore::run or Lattice::next. Per region divides the whole frontier cost by visited regions, including the half filter's final exclusion. |
| Outer engine | Total less planner and Batch::run or Program::run. Includes setup, driving, teardown and harness. Batch includes more driving work inside run, so this residual alone cannot compare scheduler efficiency. |
| Allocator | Rust alloc, alloc_zeroed, realloc and dealloc entry points. Call count excludes frees. |
| Memcpy | Shared libc copy/move routine at image offset 0x188a40, including realloc moves. Inlined copies stay in their callers. |

### Lineitem LIKE

| Thousands of instructions | Present before | New before | Present after | New after | Gap after |
|---|---:|---:|---:|---:|---:|
| Read | 768.9 | 410.5 | 782.3 | 409.8 | -47.62% |
| Total | 308,995.7 | 277,116.9 | 309,947.2 | 271,192.3 | -12.50% |
| Open pages | 69,314.8 | 69,622.1 | 69,304.6 | 69,609.4 | +0.44% |
| Decompress | 67,109.6 | 67,080.9 | 67,095.4 | 67,083.0 | -0.02% |
| Decode | 48,365.1 | 46,631.7 | 49,312.9 | 47,354.7 | -3.97% |
| Check codes | 30,462.8 | 30,462.8 | 30,462.8 | 30,462.8 | +0.00% |
| Entries | 300.8 | 339.8 | 298.8 | 351.1 | +17.48% |
| Expression | 258.9 | 247.5 | 260.3 | 247.8 | -4.80% |
| Filter and gather | 90,285.4 | 90,276.6 | 90,284.4 | 90,278.0 | -0.01% |
| Group and sum | 0.0 | 0.0 | 0.0 | 0.0 | — |
| Assemble | 798.8 | 180.7 | 799.5 | 178.3 | -77.69% |
| Planner | 8,096.2 | 19,637.1 | 8,140.4 | 16,262.8 | +99.78% |
| Planner per region | 165.2 | 400.8 | 166.1 | 331.9 | +99.78% |
| Outer engine | 2,500.7 | 16,619.4 | 2,519.1 | 13,370.1 | +430.76% |
| Allocator | 7,052.3 | 8,696.3 | 7,304.0 | 8,388.3 | +14.85% |
| Memcpy | 12,068.5 | 6,909.6 | 13,267.7 | 7,586.4 | -42.82% |
| Allocation calls (count) | 27,705 | 29,891 | 27,713 | 28,274 | +2.02% |

### Grouped sum

| Thousands of instructions | Present before | New before | Present after | New after | Gap after |
|---|---:|---:|---:|---:|---:|
| Read | 601.7 | 397.7 | 610.2 | 390.0 | -36.09% |
| Total | 639,468.4 | 657,479.2 | 639,567.2 | 649,088.6 | +1.49% |
| Open pages | 82,205.1 | 82,439.7 | 82,198.8 | 82,391.6 | +0.23% |
| Decompress | 79,766.1 | 79,804.5 | 79,761.4 | 79,805.5 | +0.06% |
| Decode | 70,954.0 | 70,874.2 | 70,949.9 | 70,857.9 | -0.13% |
| Check codes | 48,645.1 | 48,645.1 | 48,645.1 | 48,645.1 | +0.00% |
| Entries | 290.9 | 307.6 | 292.8 | 301.6 | +3.02% |
| Expression | 0.0 | 0.0 | 0.0 | 0.0 | — |
| Filter and gather | 0.0 | 0.0 | 0.0 | 0.0 | — |
| Group and sum | 422,614.7 | 422,547.1 | 422,611.7 | 422,537.7 | -0.02% |
| Assemble | 133.1 | 139.7 | 133.1 | 139.0 | +4.48% |
| Planner | 3,699.5 | 18,697.8 | 3,720.0 | 11,277.1 | +203.15% |
| Planner per region | 75.5 | 381.6 | 75.9 | 230.1 | +203.15% |
| Outer engine | 2,043.0 | 11,780.3 | 2,056.5 | 10,902.0 | +430.12% |
| Allocator | 5,164.5 | 9,250.4 | 5,135.6 | 7,867.1 | +53.19% |
| Memcpy | 5,936.0 | 7,753.0 | 5,937.8 | 7,230.9 | +21.78% |
| Allocation calls (count) | 19,526 | 31,895 | 19,526 | 24,955 | +27.80% |

### 50% filter

| Thousands of instructions | Present before | New before | Present after | New after | Gap after |
|---|---:|---:|---:|---:|---:|
| Read | 190.4 | 97.1 | 195.7 | 97.8 | -50.03% |
| Total | 63,893.6 | 62,247.5 | 63,951.4 | 62,164.4 | -2.79% |
| Open pages | 36,382.4 | 35,118.9 | 36,381.7 | 35,114.0 | -3.48% |
| Decompress | 35,794.0 | 34,475.2 | 35,795.6 | 34,472.3 | -3.70% |
| Decode | 6,878.3 | 6,865.8 | 6,881.6 | 6,869.6 | -0.17% |
| Check codes | 12,133.8 | 11,621.8 | 12,133.8 | 11,621.8 | -4.22% |
| Entries | 60.9 | 64.1 | 61.4 | 65.1 | +6.06% |
| Expression | 723.0 | 524.3 | 723.0 | 524.2 | -27.51% |
| Filter and gather | 2,261.8 | 51.9 | 2,261.8 | 51.8 | -97.71% |
| Group and sum | 0.0 | 0.0 | 0.0 | 0.0 | — |
| Assemble | 395.2 | 97.6 | 401.1 | 99.9 | -75.09% |
| Planner | 1,743.3 | 3,870.8 | 1,764.7 | 3,718.1 | +110.69% |
| Planner per region | 67.1 | 148.9 | 67.9 | 143.0 | +110.69% |
| Outer engine | 850.5 | 3,352.4 | 861.2 | 3,423.6 | +297.56% |
| Allocator | 1,342.6 | 2,425.5 | 1,356.4 | 2,385.9 | +75.91% |
| Memcpy | 825.7 | 1,375.1 | 826.0 | 1,362.9 | +65.00% |
| Allocation calls (count) | 6,021 | 8,449 | 6,021 | 8,295 | +37.77% |

### Hits LIKE

| Thousands of instructions | Present before | New before | Present after | New after | Gap after |
|---|---:|---:|---:|---:|---:|
| Read | 109.6 | 34.5 | 111.3 | 34.3 | -69.21% |
| Total | 68,495.4 | 66,902.9 | 68,516.2 | 65,905.0 | -3.81% |
| Open pages | 24,835.2 | 25,103.2 | 24,837.9 | 25,103.8 | +1.07% |
| Decompress | 24,712.4 | 24,961.3 | 24,713.1 | 24,961.0 | +1.00% |
| Decode | 8,231.1 | 8,235.3 | 8,230.8 | 8,238.6 | +0.09% |
| Check codes | 3,813.9 | 3,813.9 | 3,813.9 | 3,813.9 | +0.00% |
| Entries | 3,387.3 | 3,388.2 | 3,387.3 | 3,388.5 | +0.04% |
| Expression | 3,186.9 | 3,189.6 | 3,186.4 | 3,188.6 | +0.07% |
| Filter and gather | 18,277.4 | 18,278.2 | 18,277.9 | 18,277.8 | -0.00% |
| Group and sum | 0.0 | 0.0 | 0.0 | 0.0 | — |
| Assemble | 121.4 | 24.6 | 121.0 | 25.5 | -78.90% |
| Planner | 885.0 | 2,684.4 | 888.0 | 2,028.0 | +128.39% |
| Planner per region | 98.3 | 298.3 | 98.7 | 225.3 | +128.39% |
| Outer engine | 482.7 | 1,827.6 | 488.1 | 1,492.5 | +205.81% |
| Allocator | 621.6 | 1,233.1 | 628.9 | 1,206.7 | +91.87% |
| Memcpy | 1,553.8 | 1,601.3 | 1,551.6 | 1,596.2 | +2.87% |
| Allocation calls (count) | 2,886 | 3,585 | 2,886 | 3,437 | +19.09% |

## What ran and what changed

**LIKE.** Both engines evaluate the string kernel once per table, then
gather its truth bits by u32 code. For l_shipmode LIKE '%AIR%' this means
49 calls to vortex_functions::like::execute_like on 343 entries (seven
each), followed by 49 eval_codes_mask calls. The output is l_linenumber.
For SearchPhrase LIKE '%a%' it means nine calls on 20,397 entries, nine
gathers and RegionID output. The self counts of eval_indices::<u32>
match exactly (89,951,038 and 18,216,604 respectively). The expensive
work here is the code loop. No second LIKE or second code gather appeared.

**Grouped sum.** Both keep l_linenumber encoded right through Slots::sum_dict.
Both group l_returnflag by codes in try_eval_dict_key_group_by. Each of
the 49 batches has a three-entry key table and seven-entry argument table.
There are 49 calls to each kernel, 6,021,120 dict_code_index::<u32> calls,
and three partial rows per batch (147 handed over, three merged keys).
Neither path expands the measure to a dense column. The grouped emit step
assembles a struct of array references. The schema-bound Groups operation
shares key and measure expressions across programs where a per-batch
closure previously rebuilt them.

**50%.** For l_orderkey < 3,000,000 the present scan compares the boundary
dictionary once and gathers a group of codes. Serial makes 12 zone
comparisons and one residual primitive comparison, with a single
Dict::execute and primitive take on the surviving boundary page. Page
proofs save five decompressions and the full-group gather. Both emit
25 batches of l_linenumber. The difference in representation here follows
the smaller residual selection.

### Excess work by group

| Group | Cause and disposition |
|---|---|
| Opening and decompressing | More separate extent and description work on lineitem. The hits difference is inside the same 27 Snappy page calls. No extra compressed pages. |
| Decode and validate | Same physical decoders. The small hits excess is inside 18 decode calls. Mandatory code range checks match at equal coverage. |
| Entries | Same tables and plain decoder. On LIKE the fused string loop matches at 64,827 self plus child instructions. Extra cost is in allocating views, array construction and buffer ownership. |
| Expression and gather | Same LIKE and code loops. Removed the boolean vector and bitmap rebuild after evaluation, retained the single mask and concatenate only split masks. |
| Selection | Deleted the sparse digest and its first-use bitmap walk. Bounds and count hash the selection, exact equality resolves collisions. Rank work waits for a possible cut. |
| Grouping and assembly | The two sum loops match. Binding once removes repeated expression work. Dictionary wrappers and the input struct still cost about 6k extra across 49 batches. |
| Planner | Repeated pricing, placement and dependency construction dominate. Dropped offers with unknown table size before cloning, reused bound field ordinals and released covered direct grouping inputs together after pricing. |
| Engine | Serial takes more frontier turns and retires explicit slots and scopes. Sum frontier calls fell from 404 to 306. No change to the concurrent engine. |
| Allocation | Slots, input lists, candidates and per-turn vectors cost more. Write inputs directly, size runs up front and keep single goals inline. Sum loses 6,940 allocation calls. |
| Memcpy | Growth moves, candidates and placement account for extra copies. Each sum decoder spends exactly 3,319,993 in u32 copies. Reserving runs reduces growth moves. |

The planner cap is still far away. For example on LIKE the direct calls
from advance to choose (3.75M), Facts::project (2.44M) and Facts::fields
(2.08M) alone exceed the 2.94M budget. On sum, fields and choose alone
cost 2.09M and 1.61M. The remaining cost spans both alternative pricing
and rebuilding the dependency layout. Skipping alternatives or giving
direct groups a separate unpriced route would lose evidence opportunities.
The simpler selection hash can increase equality comparisons for many
different masks with equal counts and endpoints on the same work. A
collision test checks exact identity.

## Eight workers

After fixing early arrival the full-file count run confirms 2,930 sum
codec calls on each side. A covered fresh leaf run now uses the same
decode address when its sibling is outstanding. Partly blocked or
previously started leaves retain their own release checks. The regression
test exercises staggered sibling completion.

The separate join-counts build checked ordered values or merged sums on
all SF30 lineitem groups and the 100 hits files. The half threshold is
90,000,000 here. These are present / joined counts from the final build.

| Case | Answers | Reads | Bytes | Codec calls | Batches each |
|---|---:|---:|---:|---:|---:|
| LIKE | 51,428,430 | 3,153 / 3,060 | 101,240,136 / 101,234,175 | 2,930 / 2,930 | 1,465 |
| sum | 3 | 2,930 / 3,046 | 65,110,062 / 65,118,800 | 2,930 / 2,930 | 1,465 |
| half | 89,987,369 | 736 / 737 | 16,870,504 / 16,723,070 | 734 / 734 | 733 |
| hits LIKE | 1,138,479 | 1,799 / 1,799 | 418,153,108 / 418,153,108 | 1,799 / 1,798 | 899 |

One quiet.sh session on node 1 with a 108s timeout, post then base.
JOIN_WORKERS=8, MALLOC_MMAP_THRESHOLD_=1000000000 and
MALLOC_TRIM_THRESHOLD_=10000000000. The lattice join-time harness ran
one warm pair then three alternating pairs for each case. Numbers are
median process CPU milliseconds including readers. Gaps are medians of
paired ratios, so dividing the displayed medians need not reproduce them.

| Case | Present before | Joined before | Gap before | Present after | Joined after | Gap after | After pairs (%) |
|---|---:|---:|---:|---:|---:|---:|---|
| LIKE | 2,186 | 2,560 | +15.4% | 2,156 | 2,492 | +15.6% | +7.7, +15.6, +21.4 |
| sum | 3,144 | 4,200 | +28.4% | 3,502 | 3,639 | +3.3% | −6.1, +11.0, +3.3 |
| half | 425 | 507 | +19.1% | 350 | 492 | +32.6% | +42.3, +31.4, +32.6 |
| hits LIKE | 3,137 | 3,409 | +9.4% | 3,050 | 3,411 | +11.0% | +8.7, +11.9, +11.0 |

Sum is noisy and its final paired median is below the 5% threshold.
Neither LIKE case closes the CPU gap. The half ratio increased as the
present side used less CPU. Serial Ir and joined process CPU measure
different drivers, inputs and costs. The serial profile alone does not
explain those gaps.

## Checks

Planner library (516 passed), addresses (5) and allocation (1) passed.
Both lattice_review mixed interpreter modes passed 20,000 cases each,
including PAGES=1. The Arrow list checks used 40 files × 50 queries
for Parquet and Vortex. Parquet differential passed 19 and lists passed
four. Generated execution passed 2,000 cases. The planner's ignored
zero-column lookahead test and the opt-in exact_reads measurement were
outside the default suites. No contention changes, page restructuring
or independent agent review in this round.

## Prediction for the code buffer

Tracing the 50% memcpy difference back through append_filtered revealed
a full output buffer move. The kernel reserves an extra SIMD vector even
on its last append. An exact-size allocation for a run can therefore
grow and copy all the previous pages. I predict that allowing the same
64 bytes at construction will remove 164k copy instructions on the half
filter and about 2.8M on serial LIKE, without changing the selected codes.
This is the same decoder for both sides, so I also expect present LIKE
to save about 4.8M. Sum and hits should see little change.
