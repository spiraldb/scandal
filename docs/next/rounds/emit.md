# Emit

Next takes Project, Unnest and Aggregate. Each host uses the same aggregate rules
for both engines. DataFusion keeps fixed-width expressions of equal or greater
width when they save no column slot. The aggregate rule can still bind them
as arguments or keys. DuckDB keeps optional Top-N bounds out of required
aggregate filters, including the one on C18. The host still checks them.

DataFusion's skip_partial converts each row to a state. DuckDB's grouped sink
already merges the same partial columns, including sums of partial counts.
Next can therefore send grouped and singleton states through one Emit schema.
No host chooses when to group. Scalars still reduce every batch, including
ExactI64 answers for whole visible zones. Empty scalar scans emit one row.

## Grouping

A local table lasts one batch. For one dictionary key, compare entries with
the surviving rows of that batch. Use direct code slots when entries fit.
Otherwise send singleton states. The next dictionary gets its own decision.

In the first million hits, UserID changes 80,610 times and CounterID six.
A run is a partial, even if the key returns later. Compare adjacent integers.
For DISTINCT and COUNT(*) on tuples compare physical string views too.
Aliases can split a run, which the host merges. Other measures on one integer
key use the existing accumulators with a slot per run.

When outlined strings reference more bytes than their buffers hold, the same
storage occurs repeatedly. For COUNT(*) on one such key, index its views.
Each bucket remembers one group. Check equality before incrementing, so
collisions only start more partials. C38 references 33 MB in 13 MB of arrays.

Use runs or shared views if they at least halve rows. For counts and DISTINCT
send singletons when these partials would not reduce bytes. Scattered tuples
stream immediately. A scattered integer may have a small domain, so it can
try the ordinary grouping kernels. After a trial that fails to halve rows or
shrink encoded bytes, skip further hashing by value. Concurrent trials can
finish. A failed plain string run trial also stops later payload comparisons.
Dictionary and integer decisions remain local. Single plain string DISTINCT
uses the keys-only hash kernel.

Resolve key gathers and compact outlined strings before measuring or exporting
groups. With counts, four integer keys retained 65,584 bytes and one string
retained 622,604. Each case now hands over less than 256 bytes.

## Measurements

Parquet ClickBench shards 0–9 (10M hits, repacked for DuckDB), TPC-H SF1.
Ohm 1.100.0-18, -Zohm-defaults=no, release, LTO off, 16 codegen units.
DataFusion compare used 16 partitions and DuckDB native suites used 8 threads.
Only aggregate pushdown changed. Quiet sessions measured process CPU per query.
Bytes sum encoded arrays before conversion, counting shared buffers per batch.
Singleton states can still exceed input bytes, e.g. wide sums and means on C33.

Off→on medians from three interleaved rounds per change (five for DuckDB C18).
Under 5% counts as level. Other plans were checked for rows.

| Query | CPU seconds | Change | Bytes handed over |
| --- | ---: | ---: | ---: |
| DuckDB C4 | 0.106→0.082 | -22.1% | 80,000,000→1,804 |
| DuckDB C5 | 0.354→0.280 | -20.9% | 80,000,000→13,234,960 |
| DuckDB C6 | 0.562→0.578 | +2.8% | 143,976,172→72,995,680 |
| DuckDB C16 | 0.459→0.409 | -10.8% | 80,000,000→25,486,882 |
| DuckDB C17 | 1.194→1.191 | -0.3% | 223,976,172→167,638,160 |
| DuckDB C18 | 1.280→1.239 | -3.2% | 223,976,172→167,638,160 |
| DuckDB C34 | 3.110→2.814 | -9.5% | 980,458,692→976,356,520 |
| DuckDB C36 | 0.447→0.411 | -8.2% | 40,000,000→18,263,864 |
| DuckDB C38 | 0.082→0.079 | -3.8% | 13,362,104→4,214,625 |
| DF C3 | 0.177→0.149 | -15.7% | 40,000,000→2,863 |
| DF C5 | 0.581→0.325 | -44.1% | 80,000,000→13,761,192 |
| DF C9 | 1.041→0.509 | -51.1% | 120,000,000→20,816,472 |
| DF C13 | 1.054→0.866 | -17.8% | 84,096,852→84,096,415 |
| DF C28 | 1.413→1.367 | -3.2% | 119,992,272→5,822 |
| DF C38 | 0.154→0.118 | -23.0% | 13,373,978→4,229,840 |

Across the changes all rows matched native and off on 24 DuckDB plans (149
rows) and 27 DF plans (232 rows), using suite ties and float tolerances.
DF C28 was level despite the smaller handoff. The CPU bar remains unverified
outside the targeted comparisons. CI profile passed 217 Next tests (2 ignored).
In the row check DF C6, C34 and C35 used 40%, 31% and 29% less CPU.
Also passed 33 grouping kernel tests (1 ignored) and 2,000 generated cases.

## Merge with row fetching and Top-N

Input selection applies before filters and aggregate evidence. A partial zone
must contribute through decoded values. A projection keeps root addresses
through LIMIT, including when it projects zero columns. Neither a partial
group nor an unnested element has a unique input address, even if the
batch happens to contain one output per input.

DataFusion binds ScanEmit for ordinary scans and late fetches. Its narrow
Top-K scan keeps a physical projection and exports positions to the sort.
It cannot also reduce or unnest. DuckDB binds the virtual column slot in
the same pass as the projection and gets the addresses from the batch.
The hosts share the density check, conversion of resident zones without
read capacity, and materialization of addresses. The core checks whether
any zone has answered a measure before building residual row sets.

Line counts from /mnt/nvme/sn/loc.py with the same generated DuckDB cpp.rs
in each tree (2,211 lines). The initial working files contained conflict
markers and both alternatives.

| Crate | Emit HEAD | Trunk | Initial files | Resolved |
|---|---:|---:|---:|---:|
| scandal-next | 6,283 | 7,579 | 7,646 | 7,607 |
| scandal-next-datafusion | 710 | 738 | 846 | 791 |
| scandal-duckdb/adapter | 15,178 | 15,268 | 15,361 | 15,301 |

Ohm checks used the local target and the shared build directory. Both
oracles passed 5,000 seeds starting at zero. The simulator reported repeat
reads in 1,888 cases and repeat metadata parsing in 719. The threaded run
reported zero and 832 respectively. The 2,000 generated cases covered
6,250 executions without skips. The DuckDB workspace passed.

Both hosts matched native on 43 ClickBench queries over ten million rows
and 22 TPC-H SF1 queries, Parquet, eight threads or partitions. The checks
used the row comparators from the two examples, with deterministic tie
breaks, no timing and only the native and Next readers. DataFusion read
ten hits shards and DuckDB used dq10. Logs are in target/m-df-*.log and
target/m-du-*.log.

The 267 enabled core unit tests passed in release mode. Running the two
ignored core cases separately reproduced both documented gaps.
`a_chunk_that_describes_itself` read 160,000 bytes before filtering, and
`finished_empty_projections_bound_lookahead` built 512 groups behind the
blocked head. Neither test changed. The ignored timing studies were skipped.

The full scandal-next* test run passed 567 tests with 13 ignored. This
included 270 core unit tests with the workspace features. The ignored
Parquet URL projection case passed separately on ten million hits.
DuckDB passed 369 tests with three ignored. The shipped scandal,
scandal-parquet and scandal-datafusion checks passed 1,474 with 29 ignored.
