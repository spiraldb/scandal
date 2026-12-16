# Declarative lowering and the cost of deferred metadata

Scandal owns decisions about optional reads, admission, evidence and cuts. A format describes physical extents, facts, required inputs and legal decoding boundaries. A cache hit can satisfy an input. Enabling a cache cannot create demand for one.

## Ownership audit

| Boundary | Decision in Scandal | Physical contract |
|---|---|---|
| Scan | The predicate planner selects the residual row set, an evidence wave or exact evaluation. Ready and issued work share dictionary binding. | A reader advertises supported inputs and returns arrays or scoped proofs. |
| Parquet | Apply footer evidence first. Request page tables for remaining demand, or concrete cuts when a synchronous field consumer needs them. Price cuts from projected bytes and available workers. | The reader maps leaves to offsets, supplies each column's own pages and exposes Bloom separately. An unindexed peer can contribute a whole-group bound. |
| Vortex | The opening planner resolves useful resident inputs before cold ones, including live generations. The same planner serves the DataSource bridge. Scandal cuts the surviving spans. | The format describes chunk boundaries and zone tables. Chunks without a table remain unknown. |
| DuckDB storage | The planner admits missing metadata blocks and limits optional parallel directory acquisition. A group can die before resolving projected fields. | The reader walks verified links, exposes descriptor costs and applies committed deletes in file coordinates. |
| Iceberg | Use manifest facts before resolving data and delete objects. Bound independent operations with the same admission limits. | Preserve pinned revisions, resolve unpinned identities before reuse, and keep partition and delete sequence rules in the adapter. |
| Hosts | DataFusion and DuckDB no longer choose eager index reads via retention policy. FFI, Tokio, probe, split and merge drive the same underlying plans. | Probes and remapping can require concrete field tables. Explicit inspection APIs can still request indexes. A lazy ordinary scan remains interruptible. |

## Matched NVMe measurements

DuckDB ran with eight threads pinned to CPUs 0–7. The data was TPC-H SF10 and a synthetic 10M-row ClickBench fixture. Each comparison ran A/B/B/A, with four timed executions per query per leg after warm-up. All three engines returned results checked against native DuckDB for every timed execution. Each pair covers 432 timed scans. The two B builds were compared separately to A at `5507a737`. The table gives medians in milliseconds for the final pair at `8f019a54`. The native column is the native Parquet control in the B legs.

| Query | Native | Scandal Parquet A → B | Scandal Vortex A → B | Parquet read calls A → B |
|---|---:|---:|---:|---:|
| Q1 | 632.54 | 621.72 → 613.27 | 351.47 → 349.39 | 638 → 637 |
| Q6 | 276.54 | 294.58 → 284.81 | 134.32 → 134.47 | 2012.5 → 2047 |
| Q12 | 321.81 | 341.38 → 338.91 | 290.24 → 301.62 | 2206.5 → 2401 |
| Q22 | 183.47 | 190.97 → 184.62 | 115.08 → 109.27 | 344.5 → 350.5 |
| CB-Q0 | 3.46 | 3.02 → 2.90 | 2.98 → 2.92 | 5 → 5 |
| CB-Q1 | 7.92 | 10.28 → 9.61 | 9.32 → 9.21 | 211 → 210 |
| CB-Q2 | 12.25 | 11.10 → 11.23 | 5.76 → 5.45 | 105 → 105 |
| CB-Q6 | 4.04 | 2.99 → 2.88 | 1.68 → 1.61 | 5 → 5 |
| CB-Q23 | 85.90 | 99.84 → 99.00 | 84.57 → 84.50 | 125 → 126.5 |

Read calls are process `/proc/self/io` syscr deltas adjusted for the counter read. They include cached reads. The files were warm, so these measurements do not establish cold device throughput. The absolute results vary between trials, especially join ordering and Q12 read counts. Vortex Q12 was 3.9% slower with 2.6% more CPU despite fewer read calls. Its wall time moved in both directions across the two comparisons. Parquet Q12 still used about 195 more calls. Scandal Parquet trailed native most on CB-Q1 by ratio and Q12 by elapsed time in this sample.

### Investigation

In the first pair, deferred Parquet at `e733af29` took Q6 from 294.31 to 318.32 ms and Q12 from 340.61 to 374.66 ms. Q1 used 1,584 read calls against 639. Coalescing nearby metadata recovered Q1's read count. It left Q6 at roughly 313 ms. The extra CPU came in part from repeating footer proofs before and after page refinement.

Eight Q6 executions sampled with Linux perf at 799 Hz using the user CPU clock put 3.25% of baseline samples, 8.74% with coalescing alone and 3.84% after proof reuse inside the uncached proof evaluator. No lost records appeared. Matched off-CPU periods longer than 1 ms numbered 143, 113 and 123 across active sampled threads. These are scheduler switch intervals within query windows. They do not establish what a worker was waiting for. The CPU profile and independent removal experiments point to repeated proof work.

Scandal now publishes passive sibling ranges alongside actual demand. They cannot initiate a read. A scope generation bounds admission to 4,096 hints and one coalescing span of useful bytes. A cancelled consumer never makes sibling metadata mandatory. The planner binds positive proofs by expression and original row coverage, and presents them to the worker only when an entire child is covered. Live inputs retain their normal checks.

## Other paired cases

- For a 30-column DataFusion sorted probe with metadata retention, registration fell from 1,966,483 to 65,536 bytes, with no page-index reads during registration. Execution fetched only the key's 63,056 index bytes. Total bytes fell from 2,189,687 to 351,796 and GETs rose from 5 to 12. The uncached case was unchanged.
- Pinned Iceberg discovery and scan fell from two HEADs and two GETs to one suffix GET for both formats. Parquet transferred 5,179 → 3,822 bytes and Vortex 11,088 → 8,804. The small in-process fixture took about 160 ms either way.
- On a 99-column DuckDB image with 260,000 rows, opening and filtering fell from 2,273,280 to 1,454,080 bytes, with 8 → 30 GETs. On the in-memory local driver, median time across 41 fresh schedulers was 3.44 → 3.45 ms with known length and 3.59 → 3.81 ms with unknown length.
- At 30 ms injected per nonempty dispatch wave, parallel directory discovery reduced 25 waves to 4 and elapsed time from 762 to 127 ms. This spent 4,206,592 bytes vs 3,387,392. With host-accounted reads, the serial fallback retained the 25 waves and took 765 ms. This case models delayed storage. It is not a live cloud measurement.

## Opening policy follow-up

The same 99-column fixture now keeps the catalog independent of the free
list. Required pointers and optional directory offers issue together.
Capping the number of active requests and discarding all excess ranges
increased the delayed workload from 4 to 15 submission waves in a local
replay without the injected sleep. Keeping the excess as passive ranges
restored 4 waves without spending the slot reserved for demand.

With 30 ms injected per wave, the pointer walk took 760 ms and read
3,387,392 bytes across 30 GETs. Parallel discovery took 127 ms and read
4,239,360 bytes across 10 GETs. Host accounting retained the 25-wave
walk at 762 ms. This tradeoff is specific to the high-latency profile.
The local in-memory comparison of eager and deferred discovery took
3.14 and 3.16 ms with a known length, or 3.20 and 3.23 ms without one.
These are medians over 41 fresh schedulers per case.

The delayed test uses independent storage submissions. Separate fault tests
withhold the free list and the initial tail, check progress at one and two
slots, and inject stale lengths and revision conflicts. An optional read
that outlives its consumer remains charged until its acknowledgement.

## Reproduction

Use the same optimized `samply` profile with 16 codegen units and debug info off on both revisions. The comparison harness uses `SF=10 READERS=duckdb-pq,scandal-pq,scandal-vx VORTEX_SCAN=v1` and `--threads 8 --iters 4 --query Q1,Q6,Q12,Q22,CB-Q0,CB-Q1,CB-Q2,CB-Q6,CB-Q23`. The SF variable selects the data directory. Read results by engine name from the row records. The fixed human-readable banner and positional summary cannot label a subset of engines reliably.

The storage fixtures run with the following commands in a trusted Ohm build environment.

```sh
cargo +ohm test --profile ci -p scandal-datafusion --all-features --test io_budget_e2e -- --nocapture
cargo +ohm test --profile ci -p scandal-parquet --all-features --lib format::tests::acquisition
cargo +ohm test --profile samply -p scandal-duckdb-format --lib paired_wide_scan -- --ignored --nocapture --test-threads=1
```
