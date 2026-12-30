# Runtime filters

A `WHERE` clause is fixed before a scan opens its first file, yet the most selective filter in a query often does not exist when scanning begins. A hash join learns which keys can match only once its build side finishes. A Top-N query (`ORDER BY ... LIMIT K`) learns the worst key tuple it still wants only after inspecting its first `K` rows (including any offset), and tightens that cutoff as better rows arrive.

ScanDAL handles both through one mechanism. Join bounds and Top-N cutoffs feed the same [evidence lattice](evidence.md) as static predicates, wrapped as [`Advice`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition.rs).

## Why a runtime filter is only a hint

A static `WHERE` predicate belongs to ScanDAL alone: rows settled as `in` skip exact evaluation, and the host never checks it again. A runtime filter differs because the host always checks emitted rows again. A hash join probes its own hash table; a Top-N sort merges and slices the surviving candidates.

Because the host performs the final check, `Advice` can only settle rows as `out`, never `in`. Survivors stay `maybe` until the remaining filters and the host see them. Late arrival is harmless: a hint may be absent at open, read from a stale snapshot, or ignored altogether without changing the answer. For the same reason, a scan carrying `Advice` never enforces a `LIMIT` itself, since stopping after `N` rows that passed a loose hint would return too few rows once the host discards misses.

Two invariants must hold for every hint:

- It may only tighten. Once a snapshot marks rows `out`, their pages are skipped and their reads vanish; those rows never come back. If a later update could loosen and admit previously rejected rows, the scan would drop matches. `Advice::new` therefore allows dynamic nodes only under `AND` and `OR`, never under `NOT` or arbitrary functions, with static arguments below them.
- It must be infallible. Evaluating a throwing expression on rows the host would discard, or ahead of a static guard, could fail a valid query. Fallible hints are rejected at bind time, and a live source with no bound yet stays silent until a safe bound arrives.

On grouped aggregates, `Advice` applies only to direct grouping keys. Dropping whole groups by key is safe; dropping rows inside a surviving group would corrupt `COUNT` or `SUM`.

## Running before the hint arrives

Blocking a probe scan until the build side finishes stalls the query whenever the build is slow or large. Scanning ahead without restraint wastes I/O on rows an arriving filter would have dropped.

ScanDAL starts scanning immediately, while putting work a hint cannot remove first. Before publication, static `WHERE` filters run as usual. Even after publication, until a hint has been measured, any unguarded static filter runs ahead of an advisory test needing its own I/O. That static filter must run on surviving rows anyway, and if it clears a stretch, the hint's key column is never read. When that key column is already resident, the hint can run right away.

Read-ahead stays bounded too. A scan with `Advice` starts its read-ahead window at the worker count (see [I/O scheduling](io.md)). Whenever a late hint wipes out a stretch opened ahead of the earliest unfinished delivery, the window halves from the exposure reached, floored at the worker count.

Once a hint arrives or tightens, ScanDAL applies it at every remaining stage without issuing extra I/O:

```mermaid
flowchart LR
    A["Catalog / footer stats"] --> B["Page stats"]
    B --> C["Filter eval"]
    C --> D["Payload decode"]
    D --> E["Batch handoff"]
    H["Advice update"] -.-> A
    H -.-> B
    H -.-> D
    H -.-> E
```

When opening files or planning stretches, the scheduler refreshes hints and re-judges resident statistics to drop whole files or strips. After static filters settle, and again when payload bytes land just before decoding, [`File::current`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/advice.rs) refreshes hints. If every input column of an updated hint is already decoded, ScanDAL filters surviving rows before decoding payload pages; empty pages drop their raw bytes untouched. A final check runs just before batch assembly, discarding newly rejected rows before handoff.

## Pruning files, pages, and gaps between keys

Because `Advice` compiles into the same condition tree as static filters, one update prunes files, pages, and rows alike. On multi-key Top-N queries, separating the leading key avoids reading trailing columns: for `ORDER BY amount DESC, customer ASC`, the full cutoff `(amount > 950) OR (amount = 950 AND customer <= 42)` mentions both columns, so ScanDAL also emits `amount >= 950` to drop files and pages from `amount` statistics alone.

For integer join keys, a `[min, max]` bound misses gaps inside the build set. Suppose a join's build side on `orders` holds two clusters of `customer` IDs, `10..20` and `990,000..990,010`. Its range is `[10, 990,010]`. A Parquet page whose `customer` statistics span `[100,000, 120,000]` sits inside that range and survives a `[min, max]` check, even though zero build keys lie there.

<!-- FIGURE integer-gap-pruning: Number line from 0 to 1,000,000 showing build-key clusters at 10..20 and 990,000..990,010, a grey [min, max] bar spanning 10..990,010, and four Parquet pages below: Page 0 [0, 50] (kept), Page 1 [100,000, 120,000] (rejected in gap), Page 2 [500,000, 520,000] (rejected in gap), Page 3 [980,000, 1,000,000] (kept). Caption: Min/max bounds keep all four pages; an integer interval probe drops Pages 1 and 2 from page statistics alone. -->

ScanDAL catches those gaps in two ways. For an explicit `IN` set, judging a zone binary-searches the sorted keys against `[lo, hi]` and drops zones in a gap. For a host-owned integer bitmap, the host attaches an interval probe via `Advice::with_integer_lookup`; any integer zone `[lo, hi]` where that probe returns `false` settles as `out`, provided `NULL` never matches.

Hosts without a native bitmap can use [`JoinFilter`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/join.rs). As non-negative integer build keys arrive, it packs them into a direct-address bitmask capped at the estimated size of one build key column and available memory, falling back to `[low, high]` for negative or sparse keys. Row evaluation reuses the dictionary-code gather path.

## Earning its keep on every row

Checking statistics against a hint is cheap, yet testing every row is not. When a fact table joins a complete dimension table and 98% of rows match, evaluating a join filter in the scan burns CPU for almost no reduction. If the hint probes the host's hash table, every matching key gets hashed twice: once in the scan and again in the join.

ScanDAL prices row-level advice online ([`advise`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/finish.rs)). Each hint gets a trial to measure its rejection rate and CPU per row, while ScanDAL times the gap between handing out a batch and the worker returning to `step()` to measure the host's per-row cost.

Once tried, a hint becomes optional as soon as host cost is known or it rejected zero rows. On later stretches, ScanDAL weighs its unread I/O, decode, and evaluation CPU against the downstream filters, output columns, and host work it avoids, skipping it when it loses.

Because data is often clustered, skipped stretches earn credit toward occasional single-stretch re-probes, spaced quadratically in past trials and discounted by past hits. If a re-probe cuts rows, the hint regains its place. A newer generation resets its history for a fresh trial.

## Top-N: visiting promising data first

A Top-N scan generates its own runtime filter, so visiting order decides how early the cutoff tightens.

Take five daily Parquet files of `orders` (1,000,000 rows each) for `SELECT customer, amount, note FROM orders ORDER BY amount DESC LIMIT 10`, where amounts trended upward and File 5 has its 10th-largest order at `950`:

| File | `amount` `[min, max]` | File order (`1 -> 5`) | Promising-first (`5 -> 1`) |
| --- | --- | --- | --- |
| File 1 | `[10, 200]` | Read `amount`, cutoff `>= 195` | Pruned (`200 < 950`) |
| File 2 | `[15, 350]` | Read `amount`, cutoff `>= 340` | Pruned (`350 < 950`) |
| File 3 | `[20, 500]` | Read `amount`, cutoff `>= 490` | Pruned (`500 < 950`) |
| File 4 | `[25, 800]` | Read `amount`, cutoff `>= 780` | Pruned (`800 < 950`) |
| File 5 | `[600, 1200]` | Read `amount`, cutoff `>= 950` | Read `amount`, cutoff `>= 950` |

Physical order reads all 5,000,000 `amount` values because each file beats the previous cutoff. Visiting File 5 first publishes `amount >= 950` at once; even File 4 (`[25, 800]`), which overlaps File 5 (`[600, 1200]`), settles as `out` from footer statistics. Only 1,000,000 keys are decoded, and `customer` and `note` are read only for the 10 winners in File 5.

When output order is unconstrained and there is no plain `LIMIT`, ScanDAL encodes each zone's `[min, max]` on the leading sort keys as order-preserving unsigned integers (accounting for direction, null placement, and widened missing trailing keys). It reorders unopened file groups and strips inside opened files by their best possible key ([`order.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/order.rs)), without waiting for unopened footers.

Across workers, each seat keeps a local winner set ([`topn.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/topn.rs)) instead of locking one shared heap. Within a stretch, a seat filters the leading key against its local `K`-th value before evaluating trailing keys. Once it holds `K` rows, compare-and-swap publishes its `K`-th tuple whenever it improves the shared cutoff, immediately helping every other worker. Periodically, one seat tries non-blocking locks on the others to tighten the global cutoff from whichever seats are free; because seats visit disjoint stretches, any `K` distinct rows prove a sound bound.

Output-only columns wait during ranking, and evicted stretches retire without reading payload. Once ranking finishes, a final merge selects the winners and reads their payload (on an idle link while the last key reads finish, provisional winners may issue hint reads that are withdrawn if winners change).

Published cutoffs are always inclusive (`>=` for `DESC`, `<=` for `ASC`) so ties at the `K`-th value are never pruned away. For a complete unstable sort, each seat keeps at most `K` rows. When only a key prefix is pushed down, or when the host needs a stable sort (where input position breaks ties), ScanDAL keeps every boundary tie for the host to resolve. If any static `WHERE` filter can fail, Top-N still ranks locally yet publishes no cutoff so losing files are still tested for errors.

## What each host provides

| Host | Live join filters | Integer zone gaps | Top-N pushdown |
| --- | --- | --- | --- |
| [DataFusion](../engines/datafusion.md) | Native bounds + gated hash probe | `KeyRangeBitmap` | `PushTopN` (`Wanted::TopN`) |
| [DuckDB](../engines/duckdb.md) | Dynamic bounds, `PrefixRangeFilter`, `BloomFilter` | `PrefixRangeFilter` | `plan_topn` (`Wanted::TopN`) |
| [Polars](../engines/polars.md) | No public hook (plan-visitor workaround) | None | Plan-visitor workaround |

DataFusion splits each dynamic filter into cheap native bounds (including a relaxed single-column prefix extracted from multi-key Top-K `OR` trees) and an opaque `HashTableLookupExpr` behind a selectivity breaker: if over half of the first 1,048,576 rows pass, row-level probing stops for that generation while native bounds and bitmap pruning continue. Its `DeferProbe` rule wraps multi-input coalescers and sort-preserving merges on a join's probe side in `OnDemand` so probe scans open on first poll after the build starts, without deadlocking nested partitioned joins.

DuckDB wires integer `PrefixRangeFilter`s to both row probing and `Advice::with_integer_lookup`, and probes `BloomFilter`s through its vector lookup for integer, string, date, and decimal keys. Its `plan_topn` rule disables DuckDB's competing row-id late-materialization rewrite and clears DuckDB's own Top-N dynamic filter once ScanDAL takes over.

Polars 2.2 has no public hook for live join or Top-N filters. On its supported plan-visitor version, the adapter inspects Polars' optimized plan to push Top-N (retaining boundary ties for stable sorts) and to wire `JoinFilter` between ScanDAL scans on matching integer keys, falling back to plain scans on any other version; see [Polars](../engines/polars.md).
