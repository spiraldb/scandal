# Getting keys and positions from a host

Expose Scan for predicates and Gather for ordered requests on a pinned Rust table sharing its Store.
SQL rules pass whole shapes. Next prices alternatives, controls admission and joins reads at poll.
Hosts supply threads, clock, limits and I/O via DuckDB's filesystem or DataFusion's object_store or local files.

Paths start at DuckDB v2.0.0 src (K/adapter/build.rs:32) or DataFusion 56.0.0
datafusion-physical-plan/src (Cargo.toml:76) unless qualified. K is scandal-duckdb,
A its adapter, D scandal-next-datafusion/src and N scandal-next/src.

## Equality and IN

DuckDB offers complex filters first (optimizer/pushdown/pushdown_get.cpp:115–165, optimizer/optimizer.cpp:281,301).
A/cpp/table_scan.cpp:459 and A/src/convert/expr/mod.rs:407 accept literal lists.
DuckDB can also push a dense range or optional IN (optimizer/filter_combiner.cpp:643–699).
Leftovers can become equality, OR or a MARK join (optimizer/in_clause_rewriter.cpp:80–161).
DataFusion's TableProvider path reports exactness and guards LIMIT (D/table.rs:319–351).
Physical InListExpr can carry an array (datafusion-physical-expr/src/expressions/in_list.rs:195).
scandal-datafusion/src/expr/membership.rs:28 recognises a column or lossless cast.

Pass typed equality or IN whole before expansion, from one key to 100,000. Rust takes a typed key array.
Bind Query.filter with the other predicates and Query.emit with the projection (N/scan/host.rs:25,410).
Keep equality visible to proofs. Next derives private Keys once per IN across files (N/condition/keys.rs:27,61).
Use declared order to narrow intervals and merge or gallop on compatible decoded runs
(N/condition/keys/intervals.rs:34, decoded.rs:107).
Unsorted pages get proofs and membership. Offer indexes on either. Preserve casts,
collation, float order, NULL and NOT IN. Keep host residuals for partial translations.
Never turn a projected MARK result into a filter or infer ordering from samples.

DuckDB invalidates pushed parameters (pushdown_get.cpp:115). Snapshot binds force rebind (A/cpp/table_scan.cpp:150).
DataFusion substitutes EXECUTE arguments (datafusion/src/execution/context/mod.rs:1620).
Reuse revision-keyed metadata. Share prepared literals only for identical types, values
and comparison. Rebind changed parameters, index offers and live state on each execution.

## Join filters and key lookups

DuckDB's equality plan uses a hash join (execution/physical_plan/plan_comparison_join.cpp:244).
Finalization publishes bounds, IN or probabilistic filters to the probe scan
(execution/operator/join/physical_hash_join.cpp:1837–1946). ART uses table filters
and internal row fetch (function/table/table_scan.cpp:269,994–1065). No extension index join.
DataFusion HashJoinExec (joins/hash_join/exec.rs:1031,1663) pushes InListExpr or HashTableLookupExpr
against scan rows (joins/hash_join/shared_bounds.rs:153–171). No storage LookupJoin in joins/mod.rs:11–43.
D/exec/probe.rs:19 defers eager fan-in. D/exec.rs:179–225 and A/src/table_scan/next.rs:360
pass safe hints as Wanted::Candidates. The host checks again.

During a scan use monotone Advice on remaining work. A growing set cannot reject misses.
At open accept a final DuckDB IN or DataFusion array covering all contributing partitions
as immutable Query.filter for inner or probe-side semi equality. Keep opaque filters advisory.
Require compatible NULL semantics and safe evaluation. Keep the join for duplicates, residuals
and output. Never prune preserved or anti rows with positive IN.
A streaming index join would owe all matches, misses and completion per input ordinal.
Neither membership nor Gather supplies that. Avoid a second build or a new wait for keys.

## Late payload and position relations

DuckDB can clone a GET, project identities through Top-N or LIMIT and semi-join back
(optimizer/late_materialization.cpp:228–262,333–349). get_row_id_columns declares identity.
K/cpp/table_function.cpp:414 advertises file index plus file row. Next's positioned bind
exposes an unnamed file row (A/cpp/table_scan.cpp:244,608). Native rowid has range
pruning (storage/table/row_id_column_data.cpp:18,65). Next converts row-number ranges
and IN to Query.rows (A/src/scan_request.rs:60, A/src/table_scan/next.rs:351).
The join still checks identity after the second scan. K/cpp/rules/topk.cpp:63–119 suppresses that rewrite
for eligible orders. DataFusion SortExec runs TopK and updates a bound (sorts/sort.rs:1801, topk/mod.rs:603).
Both paths offer Wanted::TopN and retain final sorting and fetch (D/exec/topk.rs:50–144).

Keep Next ranking with direction, null order, comparison, offset and cutoff ties for
partial orders. Where the host picks winners, offer the whole selection and deferred
field set. Have Next price payload pages saved against revisits, scatter and exposed wait.
Carry Batch::positions() (N/scan/host.rs:148) beside keys through host selection.
Fetch missing fields by Gather in winner order. Keep residual inputs early. Require
safe expressions and one pinned source. DuckDB can recognise its row-ID semi-join
after optimization and retain final sorting. DataFusion can wrap global selection
including merge and offset. Other host selections need the same surviving row lineage.

A position table from a text or vector index gets an ordinary join where identity is visible.
Expose a DuckDB rowid alias and DataFusion UInt64 position column scoped to a snapshot.
Translate file and physical offset to file * Directory::STRIDE + offset only within
that directory. Require the producing revision for external addresses. Reject stale
addresses after compaction. Keys can be looked up again against the new snapshot.
For inner equality on a bare positioned source, replace the join with a DuckDB table
in/out function or DataFusion execution node feeding positions to Gather. Zip by input
ordinal, retaining scores and repeats. Skip NULLs and invalid file offsets before announce.
Omit deleted ordinals. Use Query.rows for set restrictions. Leave outer joins intact.

## Index binding

Formats discover embedded evidence. Bind Vortex Indexed slot zero for data and
offer proofs only for recognised index kinds. Resolve Lance manifest coverage by
fragment and field ID, translating row IDs before deletes. For a sidecar the caller
or catalog supplies the mapping, data name and revision, comparison and sidecar revision.
No sibling search. Match each safe immutable conjunct at execution, never live advice
(N/condition.rs:247). Attach Index with declared Cell inputs to the file or group
(N/plan/index.rs:40–105). Coverage minus candidates rejects. Exact hits prove only
that conjunct. Retest possible hits and uncovered rows. Apply deletes independently.
Skip stale or unversioned offers and scan normally. An attached mismatch fails
(N/execution/evaluation/scheduler/file.rs:319). Never cache answers by file alone.

## Training without SQL

Neither scan accepts announced batches. Open one projected Gather per pinned epoch.
Feed the caller's seeded permutation via announce(id, positions) within batch_rows.
Allow lookahead under backpressure. Hosts drive turn, next_read and pop (N/gather/mod.rs:120,215,479,508,700).
Rust yields Delivery in announcement order with missing ordinals (N/gather/output.rs:45).
Expose the same pull as an Arrow stream with request ordinals and buffers held until release.
End and drain, cancel individual batches or abort on drop.

## Build order

Lines cover both hosts. Figures measure component potential on warm fixtures. SQL gains remain unmeasured.

| Step | Lines | Measured signal |
|---|---:|---|
| 1. Rust and Arrow take stream | 300 | [lookups2](lookups2.md) shuffled Parquet with eight announced batches visits 96 blocks vs 49,152 with one. Budget for decoded retention. |
| 2. SQL positions and shared fetch | 550 | [lookups](lookups.md) 100 Vortex positions cost 10.5 vs 36.4 CPU ms for RandomProbe. |
| 3. Typed key API and complete build sets | 200 | [lookups2](lookups2.md) 100 sorted Parquet keys need two trips, 93 ms vs 97 ms native. Expect parity when IN already reaches Scan. |
| 4. Optional indexes | 350 + 200 per kind | [index](index.md) one local Parquet key uses 13 vs 34 pages, paired CPU ratio 0.91 (0.76–1.01). At 30 ms the picker skips every sidecar. |
| 5. Host-selected payload experiment | 450 | [Q23](../probes.md) ten winners saved 211 MB, a limit of 1,024 cost 120 MB extra. Measure against Next ranking first. |
| Skip a general index join and unconditional late fetch | 0 | [Probes](../probes.md) live semi within 0.05 MB of sorted probe. Star survivors touch all 636 pages. |

Should SQL expose snapshot-scoped addresses by default or only on explicit registration?
