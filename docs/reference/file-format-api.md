# File format reference

Use this reference to add metadata, column layouts, deletes, refinements, or custom codecs to a file reader beyond [Add a file format](../extend/file-format.md). A host registers each reader with [`Formats::file`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs).

## Register a file format

A file reader implements [`FileFormat`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs) (`Debug + Send + Sync + 'static`).

| Method | Default | Obligation | Existing reader |
| --- | --- | --- | --- |
| `name(&self) -> &str` | Required | Unique, nonempty, no `\0` | [`scandal-parquet/src/lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/src/lib.rs) |
| `extensions(&self) -> &[&str]` | Required | Nonempty, unique, no `.`, `/`, `\`, or `\0` | [`scandal-arrow/src/lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-arrow/src/lib.rs) |
| `open(&self, tail: Span, session: &VortexSession) -> Cell<Arc<Plan>>` | Required | Parse the file into a [`Plan`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) | [`scandal-tablet/src/lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-tablet/src/lib.rs) |
| `options(&self) -> &[OptionSpec]` | `&[]` | Distinct, nonempty, `\0`-free option names | [`scandal-duckdb-format/src/format.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb-format/src/format.rs) |
| `bind(&self, options: &Options) -> VortexResult<Option<Arc<dyn FileFormat>>>` | Rejects nonempty options, else `Ok(None)` | Validate options and return a configured reader or `None` | [`scandal-duckdb-format/src/format.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb-format/src/format.rs) |
| `check(&self, at: &str) -> VortexResult<Lookup<()>>` | `Ok(Lookup::Ready(()))` | Describe path prerequisites without I/O | [`scandal-duckdb-format/src/format.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb-format/src/format.rs) |
| `trailer(&self) -> bool` | `true` | `false` when the reader starts from a header | [`scandal-duckdb-format/src/format.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb-format/src/format.rs) |
| `alignment(&self) -> Alignment` | `Alignment::none()` | Minimum buffer alignment to borrow pages | [`scandal-vortex/src/lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-vortex/src/lib.rs) |
| `dense(&self) -> bool` | `false` | Every opened file has live rows at `0..plan.rows()` | [`scandal-parquet/src/lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/src/lib.rs) |

**Names and options.** `Formats::validate` enforces ASCII case-insensitive uniqueness on names and on each nonempty extension. `Formats::functions` returns lowercase stems and appends `_file` when a `TableFormat` shares the same name. Declare options with [`OptionSpec`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/options.rs) and [`Argument`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/options.rs) (`String`, `Integer`, `Unsigned`). `Formats::of` and `Formats::named` skip readers with any `required: true` option.

**Opening a file.** The `tail` passed to `open` always ends at the object length. [`Span::trailer`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/inputs.rs) caps a suffix at `Span::TRAILER_BYTES` (65,535 bytes). Object stores issue that suffix read on a cold cache only when `trailer()` is `true`. When the size is already known on object storage, [`Span::first`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/inputs.rs) can pass the entire file to `open`.

Inside `open`, use [`Cell::read`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs)`((tail, None::<Span>), parse)` to parse the supplied suffix. Use [`Cell::trailer`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs)`(object, size, parse)` when constructing a suffix from a known object number and size. Both forms let `parse` return [`Step::More`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/inputs.rs)`(Span)` once to fetch a missing prefix.

**Callback rules and bounds.** Every callback in `open`, cells, and codecs must stay pure and synchronous. Never perform I/O, hold blocking locks across waits, spawn threads or runtimes, or read clocks. Violating this can deadlock host worker pools or bypass host scheduling and cancellation.

Every [`Span`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/inputs.rs) has a `u64` `offset` and a `u32` `len`. Verify that `offset.checked_add(u64::from(len))` fits within the object length, and use checked arithmetic for row counts. Out-of-range spans fail only when the host executes the read, and overflowing row counts panic or wrap addresses.

**Checks, alignment, and density.** Hosts run `check` as a [`Lookup`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/lookup.rs) before sampling or opening a file and abort on error. `Formats::max_alignment` sets the alignment stores use for read buffers. `Formats::file` wraps a reader with `dense() == true` to fail `open` if `!plan.is_dense()`. Table formats rely on `dense()` to count physical rows from manifests without opening files, so returning `true` for sparse files can return a wrong `COUNT(*)` before open.

## Rule out rows without reading values

**Zone statistics.** Build a [`ZoneTable`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/zones.rs) with `ZoneTable::try_new(dtype, row_ends, ZoneColumns, ctx)` or `ZoneTable::from_zones(dtype, row_ends, &[Zone], ctx)`. Use `Zone::from_constant` for a one-value zone and `ZoneTable::single_zone` to project one row group's entry onto a child node. Attach a table directly to a column with [`Plan::with_zones`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs)`(cell)`. Attach tables to a row or struct node by relative [`FieldPath`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) with [`Plan::with_field_zones`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs)`(get)`, where `get` maps `&FieldPath` to `Option<Cell<ZoneTable>>` and returns `None` for unknown paths. Defer construction with [`Cell::zones`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) or [`Cell::derived`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs).

| Field | Type | Promise |
| --- | --- | --- |
| `row_ends` | `Arc<[u64]>` | Ascending exclusive ends covering `0..plan.rows()` |
| `min` | `Option<ArrayRef>` | Lower bound per zone, may round down |
| `upper` | `Option<InclusiveUpper<ArrayRef>>` | At least every non-null, non-NaN value |
| `null_count` | `Option<ArrayRef>` (`u64`) | Exact nulls per zone (`<= zone_len`) |
| `nan_count` | `Option<ArrayRef>` (`u64`) | Exact NaNs per zone (`null_count + nan_count <= zone_len`) |
| `min_exact`, `max_exact` | `Option<Mask>` | Set bits certify an attained non-null bound |
| `sum` | `Option<ArrayRef>` | Complete per-zone total in accumulator type, `f64` rounding allowed |
| `sum_skips_nans` | `bool` | `true` when a published float sum skips NaNs |
| `distinct_count` | `Option<ArrayRef>` (`u64`) | Exact distinct non-null values (`<= zone_len - null_count`) |
| `estimated_distinct` | `Option<ArrayRef>` (`u64`) | Planning estimate of distinct non-null values |

Null entries in any [`ZoneColumns`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/zones.rs) array mean unknown. Truncated upper bounds must round up or be omitted. `ZoneTable::try_new` validates types, lengths, and count sums. It also drops NaN bounds and widens signed-zero float bounds (`-0.0` for `min`, `+0.0` for `upper`).

Under a nullable struct, statistics describe physical child values and exclude nulls caused by absent enclosing structs. Call [`ZoneTable::including_parent_nulls`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/zones.rs) only when every statistic counts absent enclosing structs as nulls and ignores hidden child payloads. ScanDAL requires `including_parent_nulls` before answering metadata aggregates on fields under nullable structs.

For pruning, ScanDAL evaluates each [condition](glossary.md#condition "One of the parts of a filter that are joined by AND.") against zone bounds and counts. On float columns, it requires `nan_count == Some(0)` before proving any comparison true or certifying bounds. For cardinality estimation, `ZoneTable::column_facts` reads bounds, counts, and `estimated_distinct`. `estimated_distinct` is planning-only and never proves a filter result.

ScanDAL trusts validated zone claims at query time. Unsound bounds, counts, or `including_parent_nulls` claims silently drop matching rows, skip required checks, or return wrong metadata aggregates. Existing reader: [`scandal-parquet/src/stats.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/src/stats.rs).

**Bloom filters and membership indexes.** Implement [`Membership`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/zones.rs) with `excludes(&self, clause: &MembershipClause) -> bool`. Optionally override `excludes_range(&self, clause: &MembershipClause, rows: Range<u64>) -> bool`, whose default calls `excludes`. Attach the index to a `ZoneTable` with [`ZoneTable::with_membership`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/zones.rs). Register it on a plan with [`Plan::with_membership`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs)`(get)`, where `get` maps `&FieldPath` to `Option<Cell<ZoneTable>>` and returns `None` for unknown paths.

You promise `excludes` and `excludes_range` return `true` only when no stored value in the covered rows equals any literal in [`MembershipClause::literals`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/membership/mod.rs) under `clause.float_order`. A false exclusion silently drops matching rows. `ZoneTable::single_zone` drops attached membership indexes because row coordinates change.

ScanDAL extracts membership clauses from `col = lit`, `lit = col`, `col IN (...)`, `list_contains(lit_list, col)`, and same-column `OR` of those over nonempty non-null literals. ScanDAL prices `with_membership` cells separately from `with_field_zones` and reads them only when a matching clause exists and the read is expected to save work. Existing reader: [`scandal-parquet/src/bloom/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/src/bloom/mod.rs).

**Row indexes.** Construct [`Index::new`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/index.rs)`(object, snapshot, condition, cost_ns, answer)` and attach it with `file.with_index(Arc::new(index))` on the file or group whose physical coordinates it uses. `answer` is a `Cell<`[`Candidates`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/index.rs)`>` producing `{ coverage: RowSet, rows: RowSet, exact: bool }`.

- **Snapshot.** `object` resolves in the declaring scope to the pinned nonempty `snapshot` revision.
- **Inputs.** `answer` declares all its inputs up front.
- **Candidate sets.** `coverage` lies in `0..plan.rows()` in physical coordinates before deletes, and `rows` is a subset of `coverage`. Every matching row inside `coverage` must appear in `rows`. When `exact` is `true`, every row in `rows` must satisfy `condition`.
- **Cost.** `cost_ns` estimates initial CPU time in nanoseconds, excluding declared reads.

ScanDAL matches `condition` against individual bound conjuncts and compares index cost against scanning. Uncovered rows outside `coverage` are evaluated normally. Covered misses (`coverage \ rows`) are rejected. Candidates in `rows` are accepted without re-evaluating `condition` when `exact` is `true`, and otherwise remain to be tested.

Omitting a matching row from `rows` silently drops it, and setting `exact: true` on a non-matching row silently emits it. Example: [`scandal/src/plan/index.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/index.rs).

**Sort order.** Call [`Plan::with_order`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) with [`Order::Run`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs)`(SortKey)` for the leading key of a sorted run, or [`Order::ByField`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) to look up each independently sorted field by `FieldOrdinal`. Each [`SortKey`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) sets `field`, `direction` (`SortDirection`), `nulls` (`Option<NullsOrder>`), and `comparator` (`FloatOrder`).

You promise the node's rows are independently ordered by `field` in native scalar order (bytewise for strings) under `direction` and `comparator`. Omit columns with incompatible collations. `nulls: Some(...)` promises null placement (`First` or `Last`), while `nulls: None` promises only that the non-null subsequence is ordered.

ScanDAL uses sort order to narrow zone and key-set searches on sorted runs and exposes `plan.orders()` to host adapters. A false sort order silently drops matching rows or lets host planners omit required sorts. Existing reader: [`scandal-parquet/src/file.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/src/file.rs).

## Describe column layouts

**Dictionaries.** Call [`ColumnPlan::dict`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/dict.rs)`(codes, values)`. `codes` must have an integer `DType`, and `values` must not have a struct `DType`. Nested dictionaries compose automatically. When the entry count is unknown until bytes arrive, construct `values` with [`ColumnPlan::read_entries`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/dict.rs)`(dtype, input, decode)`. For an already decoded array, use [`ColumnPlan::resident`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/dict.rs).

You promise every non-null code in `codes` is an index below the decoded dictionary's entry count. An empty dictionary permits only null codes. Null codes and null entries both yield null, and the column's nullability is the union of `codes` and `values`.

ScanDAL compiles `values` into one shared cell held on the dict node. It can evaluate infallible single-column conditions on dictionary entries instead of every row, ruling out groups without decoding codes when no entry matches. ScanDAL checks code bounds when binding decoded codes to dictionary entries, failing with an error (`dictionary code outside N entries`) if a code is out of range. Existing reader: [`scandal-parquet/src/dictionary.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/src/dictionary.rs).

**Separate null flags.** Call [`ColumnPlan::nullable`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/validity.rs)`(child, valid)`. Formats whose validity lives in the same bytes as their values (such as Parquet data pages) return a nullable array from their leaf directly instead.

You promise `child` is non-nullable and `valid` is a non-nullable `Bool` column with the same row count as `child`. Here `true` means present and `false` means null, opposite to `Plan::deletes`. Values in `child` at `false` positions are ignored. Attach null-flag statistics to `valid`. Flipping flag polarity silently swaps nulls and values.

ScanDAL reads only `valid` for queries that need only nullness (such as `IS NULL` or `COUNT(col)` on non-float columns). When values are needed, it masks `child` with `valid` while preserving dictionary encoding on codes. Existing reader: [`scandal-vortex/src/column.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-vortex/src/column.rs).

**Row groups and structs.** For top-level row groups, call [`Plan::group`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs)`(rows, dtype, fields)` or [`Plan::groups`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs)`(dtype, ends, get)` for lazy dense row groups. Row plans always have a non-nullable `DType::Struct`. For nested struct columns, call [`ColumnPlan::structure`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs)`(rows, dtype, fields, validity)`, where `validity.is_some()` matches `dtype.is_nullable()`. Use [`Children::typed`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) when a reader can decode directly into a safely promoted target `DType`.

You promise every child column has `rows` rows and matches its field `DType` or requested safe promotion target. Mismatched types or row counts fail with a `VortexError` during traversal or decode. ScanDAL opens only projected fields and applies enclosing struct validity when assembling output. Existing reader: [`scandal-vortex/src/column.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-vortex/src/column.rs).

**Duplicated struct validity.** When a nullable struct's validity is duplicated across descendant streams (such as Parquet definition levels), pass each relative path and flag column to [`ColumnPlan::struct_flags`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/file.rs). Alternatively, assemble the struct and its flags with [`PhysicalPath::bind`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/file.rs).

You promise every source passed to `struct_flags` yields the same non-nullable `Bool` flags for all `rows` rows. Disagreeing sources silently return inconsistent nulls depending on which fields are projected. ScanDAL reads parent validity from an already projected descendant when available instead of opening another stream. Existing reader: [`scandal-parquet/src/nested/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/src/nested/mod.rs).

**Lists.** Call [`ColumnPlan::list`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/list.rs)`(dtype, offsets, elements, sizes)`. Wrap the result in `ColumnPlan::nullable` when lists can be null.

| Layout | `offsets` rows | Element interval for list `i` |
| --- | --- | --- |
| `sizes: None` | `rows + 1` | `elements[offsets[i]..offsets[i + 1]]` |
| `sizes: Some(sizes)` | `rows` | `elements[offsets[i]..offsets[i] + sizes[i]]` |

`dtype` must be `DType::List(element, NonNullable)`. `offsets` and optional `sizes` must be non-nullable integer columns, with `sizes` matching `offsets` in row count. `elements` must have `DType == element` and exact element row count. Declare page bounds on `elements` in element-row coordinates. Without `sizes`, `offsets` must be non-decreasing. With `sizes`, lists may overlap or appear in any order. Out-of-range offsets or sizes fail when building `ListArray` or `ListViewArray`.

ScanDAL reads only `offsets` (and `sizes`) when a query asks only for list lengths. After filtering, ScanDAL selects only the element rows belonging to surviving parent lists and reads the pages of `elements` that contain them. Existing reader: [`scandal-tablet/src/lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-tablet/src/lib.rs).

## Mark deleted rows

Deletes attach only to a row `Plan`, never to a `ColumnPlan`. Deleted rows keep their original physical addresses so child zones stay aligned. Here `true` means deleted, opposite to `ColumnPlan::nullable`. Flipping polarity silently inverts kept and deleted rows.

| Call | Promise | Effect | Existing reader |
| --- | --- | --- | --- |
| [`Plan::deletes`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/deletes.rs)`(child, deleted)` | Opened `child`, non-nullable `Bool` `deleted` of `child.rows()` | Drops `true` rows, marks non-dense | [`scandal-tablet/src/lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-tablet/src/lib.rs) |
| [`Plan::deletes_over_exact`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/deletes.rs)`(child, deleted)` | Exact physical row count on unopened `child` | Applies `deleted` before opening `child` | [`scandal-iceberg/src/lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/lib.rs) |
| [`Plan::deleting`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/deletes.rs)`(child, set)` | Positions in `set` are `< child.rows()` | Wraps `set` via `ColumnPlan::flags` | [`scandal-duckdb-format/src/file.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb-format/src/file.rs) |
| [`ColumnPlan::flags`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/deletes.rs)`(rows, set)` | Positions in `set` are `< rows` | `Cuts::Anywhere` `Bool` leaf | [`scandal/src/plan/deletes.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/deletes.rs) |
| [`ColumnPlan::checked_flags`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/deletes.rs)`(rows, set, count, session)` | Positions `< rows`, `set.len() == count` if `Some` | Checks positions and cardinality | [`scandal-lance-table/src/lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-lance-table/src/lib.rs) |
| [`ColumnPlan::selected_flags`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/deletes.rs)`(rows, select)` | `select(live)` covers all deletes inside `live` | Calls `select(0..rows)` first, may later narrow | [`scandal-iceberg/src/deletes.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/deletes.rs) |

`Plan::deletes` skips ranges where `deleted`'s zone proves `min == true` and folds resident `sum` statistics on `deleted` into `Plan::count`. `ColumnPlan::flags` fails at leaf open if any position is `>= rows`.

`ColumnPlan::checked_flags` validates a resident `set` immediately and validates a deferred `set` when it loads. When `count` is `Some(deleted)` and `rows > 0`, it attaches a `ZoneTable` with exact `min`, `upper`, `null_count: Some(0)`, and `sum: Some(deleted)` so `Plan::count` computes live rows without decoding the mask.

`ColumnPlan::selected_flags` calls `select` over `0..rows` at construction and may later call `select` with a smaller surviving row set so the reader can skip irrelevant delete entries.

## Expose finer layouts

Choose between an optional equivalent subdivision (`Plan::with_refine` or `Plan::blocks`), required deferred contents (`ColumnPlan::packed`), and an unopened file or column (`Plan::unopened`).

| Call | Purpose | What ScanDAL does | Existing reader |
| --- | --- | --- | --- |
| [`Plan::with_refine`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs)`(self, refine)` | Optional equivalent subdivision | Picks coarse or fine by estimated cost | [`scandal-parquet/src/file.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/src/file.rs) |
| [`Plan::blocks`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs)`(lengths, leaf)` | Whole leaf plus per-block refinement | Wraps whole leaf with `Cell::ready` `Plan::lazy` when >1 block | [`scandal/src/plan.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) |
| [`Plan::lazy`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs)`(dtype, row_ends, get)` | Lazy slice concatenation | Builds only visited children and checks type and rows | [`scandal-vortex/src/column.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-vortex/src/column.rs) |
| [`ColumnPlan::packed`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs)`(rows, dtype, contents)` | Required deferred column subdivision | Resolves `contents` after selection with the batch | [`scandal-tablet/src/lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-tablet/src/lib.rs) |
| [`Plan::unopened`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs)`(rows_at_most, dtype, refine)` | Unopened file or column | Holds type and row bound until `refine` opens | [`scandal-tablet/src/lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-tablet/src/lib.rs) |

**Equivalence.** `Plan::with_refine` accepts `Shape::Leaf`, `Shape::Packed`, `Shape::Dict`, or `Shape::Validity`. You promise `refine` has the same `DType`, exact row count, row addresses, deletes, and decoded values as `self`. Coarse and fine alternatives may reference overlapping bytes. Breaking equivalence silently returns different rows depending on which path ScanDAL chooses. For `Plan::blocks`, `leaf(first_block, rows)` must build the same values whether called once for the whole range or once per block.

**Lazy, packed, and unopened nodes.** `Plan::lazy` requires ascending exclusive `row_ends`, and each `get(i)` must match `dtype` and exact slice length `row_ends[i] - prev`. `ColumnPlan::packed` requires `contents` to resolve to exact `rows` and `dtype`. `Plan::unopened` requires `refine` to match `dtype`. On a row `Plan`, `refine` may have `0..=rows_at_most` rows, and trailing addresses hold no rows. On a `ColumnPlan`, `refine` must have exact `rows_at_most` rows. Type or row-count mismatches fail with a `VortexError` when opened.

## Decode selected rows

Implement [`Codec`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) (`Send + Sync + 'static`) when a column benefits from sharing one parse across batches, skipping unselected rows, or preserving an encoded Vortex array. Build leaves with [`Codec::leaf`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs)`(&Arc<Self>, part, requests)` and [`ColumnPlan::leaf`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs)`(rows, leaf)`. Consecutive leaves from the same `Arc<Self>` are passed together to one `decode` call.

| Item | Default | Obligation | Existing reader |
| --- | --- | --- | --- |
| `type Inputs: Requests<Layout = ()>` | Required | Typed input spans or cells | [`scandal-lance-file/src/mini_block.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-lance-file/src/mini_block.rs) |
| `type Opened: Send + Sync + 'static` | Required | Immutable state safe to share across batches | [`scandal-tablet/src/price.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-tablet/src/price.rs) |
| `dtype(&self) -> DType` | Required | Exact `DType` of every leaf | [`scandal-tablet/src/fixed.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-tablet/src/fixed.rs) |
| `open(&self, part, inputs) -> VortexResult<Opening<Self>>` | Required | Pure parse returning `Step::Ready` or `Step::More` | [`scandal-tablet/src/price.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-tablet/src/price.rs) |
| `decode(&self, run, ctx) -> VortexResult<ArrayRef>` | Required | Return `run.selected()` rows of `dtype()` | [`scandal-parquet/src/chunk.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/src/chunk.rs) |
| `cuts(&self, part, opened) -> Cuts` | `Cuts::Whole` | `Cuts::Anywhere` only when slicing skips work | [`scandal-tablet/src/fixed.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-tablet/src/fixed.rs) |
| `block_end(&self, part, row) -> Option<u64>` | `None` | Exclusive end of skippable block in leaf rows | [`scandal-lance-file/src/mini_block.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-lance-file/src/mini_block.rs) |

**Inputs and disjointness.** `Inputs` uses `Span`, `Cell<T>`, `Buffer<Cell<T>>`, tuples, and trailing `Option` or `Vec` from [`plan/inputs.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/inputs.rs). Co-needed spans inside one leaf and the cells it transitively uses must be disjoint on the same object. Alternative layouts under `Plan::with_refine` may overlap. Overlapping co-needed inputs fail `scandal::audit::file` (`overlapping inputs`) and break input resolution.

**Opening and memory weight.** Returning `Step::More` calls `open` again with all inputs accumulated so far in declaration order, followed by later waves. Once `open` returns `Step::Ready(opened, weight)`, ScanDAL shares that completed `Opened` across every batch touching the leaf until the last one finishes. Charge `weight` only for bytes `opened` retains beyond `inputs`. Underreported weights overshoot memory budgets, and overreported weights trigger premature eviction.

**Decoding.** ScanDAL checks `array.dtype() == &self.dtype()` and the returned row count after every `decode`. Allocate output buffers with `ctx.allocator()` so host memory accounting covers them. Call [`Run::iter`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) to visit each leaf's [`Piece`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs), which carries `opened`, leaf-local `rows`, and a `mask` local to `rows`. Call [`Run::blocks`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) instead to intersect an internal block directory before building masks. Check `Run::all_selected` to bypass filtering and `Run::prefer_encoded` to return an encoded Vortex array when the consumer has a kernel for it. [`scandal::destination::Destination`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/gather/destination/mod.rs) is an optional helper for appending selected rows into a `BufferMut<T>`.

**Cuts and blocks.** `cuts` receives `opened: None` before `open` runs. ScanDAL splits `Cuts::Anywhere` leaves across batches and threads at [stretch](glossary.md#stretch "A range of rows in a file that is filtered together.") boundaries and keeps `Cuts::Whole` leaves intact. Point-lookup `Gather` uses `block_end` to expand decodes only to codec blocks needed by announced batches.

## Answer aggregates from metadata

ScanDAL answers unfiltered and per-zone aggregates from plan density and [`ZoneTable`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/zones.rs) statistics without decoding value pages when the required facts are present and exact (see [Aggregates](../internals/aggregates.md)). Field promises are listed under [Rule out rows without reading values](#rule-out-rows-without-reading-values).

| Metadata | Aggregates answered | Existing reader |
| --- | --- | --- |
| Dense plan (`FileFormat::dense()`, `Plan::groups`, dense `Plan::concat`) | `COUNT(*)` and whole-file `Plan::scalar_partial` | [`scandal-parquet/src/lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/src/lib.rs) |
| `ZoneColumns::null_count` | `COUNT(col)`, `NULL_COUNT(col)`, all-null `MIN`/`MAX`/`SUM` | [`scandal-parquet/src/stats.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/src/stats.rs) |
| `ZoneColumns::nan_count` | `NAN_COUNT(col)`, NaN-skipping `COUNT(col)`, NaN-propagating float `MIN`/`MAX` | [`scandal-vortex/src/stats/zone_table.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-vortex/src/stats/zone_table.rs) |
| `ZoneColumns::min_exact`, `max_exact` (`Option<Mask>`) | `MIN(col)` and `MAX(col)` | [`scandal-vortex/src/stats/zone_table.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-vortex/src/stats/zone_table.rs) |
| `ZoneColumns::sum`, `sum_skips_nans` | Overflow-safe integer `SUM(col)` and reassociable float `SUM(col)`/`AVG(col)` | [`scandal-vortex/src/stats/zone_table.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-vortex/src/stats/zone_table.rs) |
| `ZoneColumns::distinct_count` | `SELECT DISTINCT col` over non-null `ColumnPlan::dict` | [`scandal-parquet/src/stats.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/src/stats.rs) |

**Floats and exact bounds.** On float columns, `ZoneTable::claim` clears `min_exact` and `max_exact` unless `nan_count == Some(0)` and the bound is nonzero. NaN-skipping `COUNT(col)` requires `nan_count` in addition to `null_count`. Setting `min_exact` or `max_exact` on an unattained bound silently returns a wrong `MIN` or `MAX`.

**Sums.** `ZoneTable::try_new` accepts integer-to-integer, bool-to-integer, integer-to-scale-0 decimal, same-scale decimal-to-decimal, and float-to-`f64` sums. Publishing a sum promises a complete total in its accumulator type, neither approximate nor overflowed, with ordinary `f64` rounding allowed for floats. A published float sum propagates NaNs by default, so set `sum_skips_nans` to `true` when the writer skipped NaNs. Omit the sum if that policy is unknown and NaNs are possible. `ZoneTable::from_zones` rejects zones that mix `sum_skips_nans` policies. ScanDAL folds a float sum only when the host permits reassociation and NaN handling agrees. Floating-point `AVG` also needs `null_count`, plus `nan_count` when counts skip NaNs. A zero sum also needs proof that the zone is not all-null, from `null_count < rows`, an attained extremum, or for floats a non-zero `nan_count` or `distinct_count`. An approximate, overflowed, or mislabeled `sum` silently returns a wrong `SUM` or `AVG`.

**Constant zones.** When a nonempty zone (`rows > 0`) has `min == upper` and zero nulls (from `null_count == Some(0)` or a non-nullable type), ScanDAL treats it as a single constant even without `min_exact` or `max_exact`. It then folds arbitrary aggregates through the accumulator's constant path. For float columns, this also requires `nan_count == Some(0)` and a nonzero bound.

**Distinct over dictionaries.** On a single-key `GROUP BY` with no aggregates over a `ColumnPlan::dict` with `null_count == Some(0)`, ScanDAL emits dictionary entries without reading codes when `distinct_count` equals the dictionary's entry count. A wrong `distinct_count` silently emits unused entries.

## Share parsed metadata across files and scans

**Within-scan retention.**

| Call | Promise | Effect | Existing reader |
| --- | --- | --- | --- |
| [`Plan::holding`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs)`(self, cell)` | `cell` created once at or above users | Keeps resolved value resident while node is live | [`scandal-parquet/src/file.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/src/file.rs) |
| [`Plan::holding_bytes`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs)`(self, object, offset, bytes)` | Exact bytes of `object` at `offset` | Lends slices to later requests while node is held | [`scandal-parquet/src/footer.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/src/footer.rs) |
| [`Plan::holding_column`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/dict.rs)`(self, column)` | Shared column used below this node | Pins `column`'s dictionary cell on this ancestor | [`scandal-arrow/src/lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-arrow/src/lib.rs) |

Clone a `Cell` held with `Plan::holding` to share its resolved value across sibling columns or pages. Include `bytes` passed to `Plan::holding_bytes` in the opening cell's memory weight. Passing wrong bytes to `holding_bytes` silently corrupts every later read served from that slice.

**Cross-scan reuse.**

| Call | Key or slot | Effect | Existing reader |
| --- | --- | --- | --- |
| [`Cell::keyed`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs)`::<C>(self, object, len, part)` | `(Object, 0, len, TypeId::<C>, TypeId::<T>, part)` | Interns result in [`values::Store`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/values.rs) | [`scandal-vortex/src/file.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-vortex/src/file.rs) |
| [`Cell::keyed_range`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs)`::<C>(self, span, part)` | `(Object, span.offset, span.len, TypeId::<C>, TypeId::<T>, part)` | Interns subrange in [`values::Store`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/values.rs) | [`scandal-parquet/src/pages.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/src/pages.rs) |
| [`Cell::derived`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs)`(slots, field, make)` | `Arc<[OnceLock<Arc<T>>]>` indexed by `field` | Publishes one `Arc<T>` into a cached object's slot | [`scandal-parquet/src/file.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/src/file.rs) |

Call `Cell::keyed` or `Cell::keyed_range` before cloning the `Cell`. Calling either after cloning panics (`key before sharing`). Reuse occurs only when a `values::Store` is configured and `Object::revision` is nonempty. Cached blocks keep their allocators alive.

The parse for a keyed cell must be a deterministic function of those pinned bytes. Marker type `C` and `part` must distinguish every option or schema interpretation that changes the result. Colliding keys silently return another scan's cached value.

For `Cell::derived`, `slots` belongs to a cached parsed object, and `make` must produce a physical value independent of query bind state. Concurrent callers can both run `make` before `OnceLock` publishes one result, so construction must be repeatable.

For multi-file object numbering (`Plan::with_objects`) and `Cell::indexed`, see [Table format reference](table-format-api.md).

## Verify a reader

Call [`scandal::audit::file`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/tests/support/audit/mod.rs)`(open, bytes, session)` to check a single file at object zero. Enable it with the `audit` Cargo feature in [`scandal/src/lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/lib.rs). It verifies disjoint inputs, retained bytes, zone claims, and refinement equivalence, and returns all visible rows in physical order for comparison against independent expected rows.

Repository tests also use the internal helper [`shares::check`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/tests/support/shares.rs) to compare scan results against expected rows. See [Test a format or an engine](../extend/testing.md).
