// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! One cooperative DuckDB scan over a supplied physical plan or a lazily opened directory.

mod files;
mod statistics;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use ::vortex::array::ArrayRef;
use ::vortex::array::ExecutionCtx;
use ::vortex::array::IntoArray as _;
use ::vortex::array::VortexSessionExecute as _;
use ::vortex::array::arrays::Chunked;
use ::vortex::array::arrays::DecimalArray;
use ::vortex::array::arrays::Slice;
use ::vortex::array::arrays::SliceArray;
use ::vortex::array::arrays::Struct;
use ::vortex::array::arrays::StructArray;
use ::vortex::array::arrays::chunked::ChunkedArrayExt as _;
use ::vortex::array::arrays::decimal::DecimalDataParts;
use ::vortex::array::arrays::slice::SliceArraySlotsExt as _;
use ::vortex::array::match_each_decimal_value_type;
use ::vortex::buffer::Buffer;
use ::vortex::dtype::DecimalDType;
use ::vortex::dtype::DecimalType;
use ::vortex::error::VortexExpect;
use ::vortex::error::VortexResult;
use ::vortex::error::vortex_bail;
use ::vortex::error::vortex_err;

use crate::ObjectReader;
use crate::duckdb::duckdb_vector_size;
use crate::scan_request::FileRows;
use ::vortex::scan::selection::Selection;
use scandal::format::{ExpansionRequest, FileFormat};
use scandal::operator::scan::Scan;
use scandal::operator::scan::ScanOrder;
use scandal::plan::{Emit, PartitionSequence, Plan, RowRestriction};
use vortex::session::VortexSession;

use self::files::BoundFiles;
pub(crate) use self::files::LastFooter;
#[cfg(feature = "_extension")]
pub use self::files::file_spec;
use crate::cpp;
use crate::duckdb::BindResultRef;
use crate::duckdb::DataChunkRef;
use crate::duckdb::TableInitInput;
use crate::exporter::ArrayExporter;
use crate::exporter::ConversionCache;
use crate::native_io::DuckDbFileSystem;
use crate::native_io::ReaderScan;
use crate::registration::{Root, Source};
use crate::table_function::Cardinality;
use crate::{BindInput, PlanBinding, TableScan};

use crate::native_io::Polled;
use crate::native_io::Waiting;
use crate::scan_v3::ScandalTableScan;
use crate::scan_v3::ScandalWorker;
use crate::scan_v3::is_remote_path;
use crate::table_function::BindState;
use crate::table_function::GlobalState;
use crate::table_function::finalize_scan;
use crate::table_function::init_scan_with_projection;

/// Base rows per thread for narrow scans; scaled down by projected column count for wide scans.
/// Kept modest because DuckDB's `MaxThreads()` caps the entire downstream pipeline
/// (joins, aggregates, filters), not only scan I/O.
const BASE_ROWS_PER_THREAD: u64 = 32_768;
/// Floor on rows per thread so tiny dimension tables stay single-threaded while
/// 100K-200K tables still fan out across workers.
const MIN_ROWS_PER_THREAD: u64 = 16_384;

enum BoundSource {
    Plan(PlanBinding),
    Files(BoundFiles),
}

#[derive(Clone)]
pub(crate) struct TableBindState {
    pub bind: BindState,
    source: Arc<BoundSource>,
    file_count: u64,
    format: Option<Arc<dyn FileFormat>>,
    cleanup: Option<fn()>,
}

impl TableBindState {
    pub(crate) fn file_count(&self) -> u64 {
        self.file_count
    }
}

pub(crate) fn table_scan_bind(
    registration: &TableScan,
    client_context: cpp::duckdb_client_context,
    paths: Vec<String>,
    args: Vec<String>,
    allow_statistics: bool,
    result: &mut BindResultRef,
) -> VortexResult<TableBindState> {
    let session = &registration.session;
    let remote = paths.iter().any(|path| is_remote_path(path));
    let input = BindInput {
        args: &args,
        paths: &paths,
        session,
        remote,
    };
    let (source, dtype, rows, is_remote, format) = match &registration.source {
        Source::Files { bind, .. } => {
            let reader = bind(input)?;
            let format = Arc::clone(&reader);
            let (files, dtype, rows) = BoundFiles::bind(
                reader,
                &paths,
                &args,
                client_context,
                registration,
                remote,
                allow_statistics,
            )?;
            (BoundSource::Files(files), dtype, rows, remote, Some(format))
        }
        Source::Plan(bind) => {
            let plan = bind(input)?;
            let (dtype, rows) = match &plan.root {
                Root::Snapshot(root) => (root.dtype().clone(), Cardinality::of(root)),
                Root::Execution { dtype, .. } => (dtype.clone(), Cardinality::Estimate(1)),
            };
            let remote = plan
                .objects
                .iter()
                .any(|spec| is_remote_path(&spec.identity.location));
            (BoundSource::Plan(plan), dtype, rows, remote, None)
        }
    };
    let mut bind = BindState::from_dtype(dtype, rows, session.clone(), is_remote, result)?;
    bind.multi_file = paths.len() > 1;
    Ok(TableBindState {
        bind,
        source: Arc::new(source),
        file_count: paths.len() as u64,
        format,
        cleanup: registration.cleanup,
    })
}

/// The global state of a table scan: one shared Scan v3 across every file.
pub(crate) struct TableGlobalState {
    global: GlobalState,
    scan: ScandalTableScan,
    empty_projection_rows: Option<AtomicU64>,
    cache: Arc<ConversionCache>,
    max_threads: u64,
    session: VortexSession,
    has_wide_sum: bool,
    format: Option<Arc<dyn FileFormat>>,
    cleanup: Option<fn()>,
}

impl TableGlobalState {
    fn on_worker_idle(&self) {
        if let Some(format) = &self.format {
            format.on_worker_idle();
        }
        if let Some(cleanup) = self.cleanup {
            cleanup();
        }
    }
    pub(crate) fn cancel(&self) {
        self.scan.cancel();
    }

    /// Maximum concurrent DuckDB threads for this table scan.
    pub(crate) fn max_threads(&self) -> u64 {
        self.max_threads
    }

    /// Approximate progress percentage (`0.0..=100.0`).
    pub(crate) fn progress(&self) -> f64 {
        self.scan.progress()
    }
}

fn all_answer_from_metadata(plan: &Plan, request: &ExpansionRequest) -> bool {
    match plan {
        Plan::Lazy(node) => request.can_answer_from_metadata(node.as_ref()),
        Plan::Concat(PartitionSequence::Stored(parts)) => parts
            .iter()
            .all(|part| all_answer_from_metadata(part, request)),
        _ => false,
    }
}

/// Initializes one table-wide Scan v3 over a lazy plan per file, on DuckDB's `FileSystem`.
/// Opens no file eagerly.
pub(crate) fn table_scan_init_global(
    table: &TableBindState,
    init_input: &TableInitInput,
    output_limit: Option<u64>,
    estimated_matches: u64,
) -> VortexResult<TableGlobalState> {
    let (reader, filesystem) = match table.source.as_ref() {
        BoundSource::Plan(plan) => (plan.reader.clone(), None),
        BoundSource::Files(files) => match files.snapshot_reader(init_input.client_context())? {
            Some(reader) => (Some(reader), None),
            None => {
                // SAFETY: the client context outlives the query's global state, and DuckDB
                // runs or destroys every async task of the query before it ends.
                let fs = Arc::new(unsafe {
                    DuckDbFileSystem::new(init_input.client_context(), table.bind.session.clone())
                });
                (Some(Arc::clone(&fs) as Arc<dyn ObjectReader>), Some(fs))
            }
        },
    };
    // A direct table function emits only the requested columns, in projection
    // order. Filters still address the complete scan column list.
    let columns = init_input.column_ids();
    let projected;
    let output = if init_input.projection_ids().is_empty() {
        columns
    } else {
        projected = init_input
            .projection_ids()
            .iter()
            .map(|&i| {
                columns
                    .get(usize::try_from(i)?)
                    .copied()
                    .ok_or_else(|| vortex_err!("invalid DuckDB projection index {i}"))
            })
            .collect::<VortexResult<Vec<_>>>()?;
        &projected
    };
    let global = init_scan_with_projection(init_input, true, reader, output, &[])?;
    let io = global
        .native_io
        .as_ref()
        .vortex_expect("table scan missing native_io")
        .clone();
    let file_plan;
    let (plan, registered) = match table.source.as_ref() {
        BoundSource::Plan(plan) => {
            let registered = plan
                .objects
                .iter()
                .cloned()
                .map(|spec| io.register_object(spec))
                .collect();
            (plan, registered)
        }
        BoundSource::Files(files) => {
            let (bound, registered) = files.plan(
                init_input.client_context(),
                table.bind.dtype.clone(),
                table.bind.first_cardinality.rows(),
                &io,
                filesystem.as_ref(),
            )?;
            file_plan = bound;
            (&file_plan, registered)
        }
    };
    let base = global
        .base_request
        .as_ref()
        .vortex_expect("table scan missing base request");
    let rows = table
        .bind
        .first_cardinality
        .extrapolate(table.file_count())
        .rows();
    let projected_dtype = match base.emit() {
        Emit::Project(expr) => expr.dtype(),
        _ => &table.bind.dtype,
    };
    let projected_cols = projected_dtype
        .as_struct_fields_opt()
        .map_or(1, |s| s.nfields().max(1)) as u64;
    let rows_per_thread = (BASE_ROWS_PER_THREAD / projected_cols).max(MIN_ROWS_PER_THREAD);
    // A complete resident answer has one partial to publish. Leave the
    // actual reduction to Scan, including any fallback to physical work.
    let metadata_only = base.emit().is_scalar_aggregate() && global.filter.filter.is_none() && {
        let expanded = base.for_expansion(&table.bind.session);
        match table.snapshot() {
            Some(node) => expanded.can_answer_from_metadata(node),
            None => match &plan.root {
                Root::Snapshot(root) => all_answer_from_metadata(root, &expanded),
                Root::Execution { .. } => false,
            },
        }
    };
    // DuckDB executes `SELECT COUNT(*) FROM t` as a zero-column projection rather
    // than a pushed aggregate. When every file is resident with an exact row count
    // and no filter or row restriction applies, emit empty chunks directly from the
    // cached metadata without touching data pages or spinning up worker threads.
    let empty_projection_rows = if global.aggregates.is_empty()
        && global.filter.filter.is_none()
        && global.filter.row_range.is_none()
        && matches!(global.filter.row_selection, Selection::All)
        && projected_dtype
            .as_struct_fields_opt()
            .is_some_and(|s| s.nfields() == 0)
        && let Root::Snapshot(root) = &plan.root
        && let Some(exact_rows) = root.row_domain().exact_rows()
    {
        let rows = output_limit.map_or(exact_rows, |limit| exact_rows.min(limit));
        Some(AtomicU64::new(rows))
    } else {
        None
    };
    let max_threads = if metadata_only {
        1
    } else {
        rows.div_ceil(rows_per_thread)
            .max(table.file_count())
            .min(global.max_threads.max(1) as u64)
            .max(1)
    };
    // Cost the input needed for LIMIT + OFFSET, not the result size.
    // Preserve full parallelism when selectivity is unknown or the scan
    // may have to visit every row. The estimate never trims the input.
    let max_threads = if let Some(limit) = output_limit
        && limit < estimated_matches
    {
        let demand = (u128::from(rows) * u128::from(limit)).div_ceil(u128::from(estimated_matches));
        max_threads.min(u64::try_from(demand)?.div_ceil(rows_per_thread).max(1))
    } else {
        max_threads
    };
    let expected_workers = usize::try_from(max_threads)
        .unwrap_or(usize::MAX)
        .min(global.max_threads)
        .max(1);

    let request = global.scan_request(expected_workers);
    let scheduler = Arc::clone(io.scheduler());
    let mut builder = match &plan.root {
        Root::Snapshot(root)
            if global.filter.row_range.is_some()
                || !matches!(global.filter.row_selection, Selection::All) =>
        {
            // Row IDs belong to this execution, not the reusable snapshot.
            let selected = restrict_rows(root, &global)?;
            Scan::builder_with_scheduler(selected, request, scheduler, ScanOrder::Unordered)?
        }
        Root::Snapshot(root) => root
            .prepare(request, ScanOrder::Unordered)?
            .builder(scheduler),
        Root::Execution { dtype, create } => {
            let root = create(&scheduler)?;
            if root.dtype() != dtype {
                vortex_bail!("execution plan schema does not match the bound table");
            }
            Scan::builder_with_scheduler(root, request, scheduler, ScanOrder::Unordered)?
        }
    };
    if let Some(limit) = output_limit {
        builder = builder.with_row_limit(limit);
    }
    if let Some(binding) = &plan.binding {
        builder = builder.with_object_binding(Arc::clone(binding));
    }
    // Decouple Scandal compute morsels from the slice handed to each DuckDB worker
    // (32 x 2048-row DataChunks): natural 65K morsels pass through zero-copy without
    // extra Frontier round-trips, while oversized compute morsels (131K-1M rows) are
    // sliced and stolen across peer workers.
    const DUCKDB_OUTPUT_BATCH_ROWS: usize = 65_536;

    let mut builder = builder
        .with_session(table.bind.session.clone())
        .with_target_output_batch_rows(DUCKDB_OUTPUT_BATCH_ROWS)
        .with_predicate_timing();
    if io.has_remote_objects() {
        let budget = io.scheduler().limits().concurrency.max(1);
        builder = builder.map_options(|options| {
            options
                .with_target_pending_expansions_per_worker(budget.min(2))
                .with_max_expansion_permits_per_scan(budget)
        });
    }
    let has_wide_sum = table.bind.grouped_agg.as_ref().is_some_and(|g| {
        g.measures
            .iter()
            .any(|m| matches!(m, crate::table_function::GroupedMeasure::WideSum(_)))
    });
    let scan = ScandalTableScan::new(builder.start(), registered, io);
    Ok(TableGlobalState {
        global,
        scan,
        empty_projection_rows,
        cache: Arc::new(ConversionCache::default()),
        max_threads,
        session: table.bind.session.clone(),
        has_wide_sum,
        format: table.format.clone(),
        cleanup: table.cleanup,
    })
}

/// DuckDB's deferred fetch identifies rows in the original file domain.
fn restrict_rows(root: &Arc<Plan>, global: &GlobalState) -> VortexResult<Arc<Plan>> {
    let rows = root
        .row_domain()
        .exact_rows()
        .ok_or_else(|| vortex_err!("row selection requires exact positions"))?;
    Ok(match global.filter.file_rows(rows) {
        FileRows::All => Arc::clone(root),
        FileRows::None => Arc::new(Plan::Empty {
            dtype: root.dtype().clone(),
        }),
        FileRows::Some(set) => Arc::new(Plan::selected(
            Arc::clone(root),
            RowRestriction::Include(set),
        )),
    })
}

/// Per-thread state for a table scan: one Scan v3 [`ScandalWorker`] kept across files.
pub(crate) struct TableLocalState {
    worker: Option<ScandalWorker>,
    exporter: Option<ArrayExporter>,
    pending: Vec<ArrayRef>,
    ctx: Option<ExecutionCtx>,
}

/// Creates a per-thread worker attached to the table-wide scan. Performs no I/O.
pub(crate) fn table_scan_init_local(global: &TableGlobalState) -> TableLocalState {
    TableLocalState {
        worker: Some(global.scan.worker()),
        exporter: None,
        pending: Vec::new(),
        ctx: Some(global.session.create_execution_ctx()),
    }
}

/// Produces the next DuckDB `DataChunk` for this thread's worker, or blocks on DuckDB async I/O.
pub(crate) fn table_scan_scan(
    global: &TableGlobalState,
    local: &mut TableLocalState,
    chunk: &mut DataChunkRef,
    waiting: Waiting<'_>,
) -> VortexResult<ReaderScan> {
    let Some(worker) = &mut local.worker else {
        return Ok(ReaderScan::Finished);
    };
    if let Some(remaining) = &global.empty_projection_rows {
        let batch = duckdb_vector_size() as u64;
        let taken = remaining
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                (n > 0).then(|| n.saturating_sub(batch))
            })
            .ok()
            .map(|n| usize::try_from(n.min(batch)).unwrap_or(usize::MAX));
        chunk.reset();
        return Ok(match taken {
            Some(len) => {
                chunk.set_len(len);
                ReaderScan::HaveMoreOutput
            }
            None => {
                local.worker = None;
                global.on_worker_idle();
                ReaderScan::Finished
            }
        });
    }
    if !global.global.aggregates.is_empty() {
        loop {
            match global.scan.next_array(worker, waiting) {
                Polled::Ready(Some(res)) => {
                    drop(res?);
                }
                Polled::Blocked(wait) => return Ok(ReaderScan::Blocked(wait)),
                Polled::Ready(None) => {
                    // Publish the partial before surrendering membership. Any
                    // worker observing a drained scan now sees every contribution.
                    let merged = worker.take_accumulators().and_then(|mut partial| {
                        let mut agg = global.global.aggregate_state.lock();
                        if let Some(combined) = agg.v3_accumulators.as_mut() {
                            combined.merge_from(&mut partial)?;
                        }
                        Ok(())
                    });
                    if let Err(err) = merged {
                        global.scan.cancel();
                        return Err(err);
                    }
                    local.worker = None;
                    global.on_worker_idle();
                    return Ok(
                        if global.scan.is_drained()? && finalize_scan(&global.global, chunk)? {
                            ReaderScan::HaveMoreOutput
                        } else {
                            ReaderScan::Finished
                        },
                    );
                }
            }
        }
    }

    if local.exporter.is_none() {
        let array = match local.pending.pop() {
            Some(array) => array,
            None => loop {
                match global.scan.next_array(worker, waiting) {
                    Polled::Ready(None) => {
                        local.worker = None;
                        global.on_worker_idle();
                        return Ok(ReaderScan::Finished);
                    }
                    Polled::Ready(Some(res)) => {
                        let array = res?;
                        if !array.is_empty() {
                            // A scan batch can join chunks from multiple layout chunks.
                            // Canonicalizing it would decode their dictionaries, so export
                            // each chunk individually (matching V1's `file_reader.rs`).
                            break match array.as_opt::<Chunked>() {
                                Some(chunked) => {
                                    local.pending.extend(chunked.chunks().into_iter().rev());
                                    local.pending.pop().unwrap_or(array)
                                }
                                None => array,
                            };
                        }
                    }
                    Polled::Blocked(wait) => return Ok(ReaderScan::Blocked(wait)),
                }
            },
        };
        if array.is_empty() {
            chunk.reset();
            return Ok(ReaderScan::HaveMoreOutput);
        }
        let mut ctx = local
            .ctx
            .take()
            .unwrap_or_else(|| global.session.create_execution_ctx());
        let array = if global.has_wide_sum {
            narrow_dec39_to_dec38(array, &mut ctx)?
        } else {
            array
        };
        local.exporter = Some(ArrayExporter::try_new_from_array(
            array,
            &global.cache,
            ctx,
        )?);
    }

    let exporter = local.exporter.as_mut().vortex_expect("no exporter");
    exporter.export(chunk, global.global.file_row_number_column_pos)?;
    if exporter.is_exhausted()
        && let Some(exporter) = local.exporter.take()
    {
        local.ctx = Some(exporter.into_ctx());
    }
    Ok(ReaderScan::HaveMoreOutput)
}

/// Relabels top-level `Decimal(39, 0)` wide-sum partials emitted by Scandal's
/// `IntegerSum(SumWidth::Wide)` to DuckDB's widest supported `Decimal(38, 0)`
/// without copying the `i128` buffer or materializing sibling struct fields.
fn narrow_dec39_to_dec38(mut array: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
    const DEC38_MAX: i128 = 99_999_999_999_999_999_999_999_999_999_999_999_999;
    let target = DecimalDType::new(38, 0);
    let mut base_offset = 0usize;
    let mut len = array.len();
    while let Some(slice) = array.as_opt::<Slice>() {
        base_offset += slice.slice_range().start;
        len = slice.slice_range().len();
        array = slice.child().clone();
    }
    let slice_end = base_offset + len;
    let struct_arr = if let Some(struct_arr) = array.as_opt::<Struct>() {
        struct_arr.into_owned()
    } else {
        let sliced = if base_offset == 0 && len == array.len() {
            array
        } else {
            array.slice(base_offset..slice_end)?
        };
        base_offset = 0;
        sliced.execute::<StructArray>(ctx)?
    };
    let slice_end = base_offset + len;
    let struct_len = struct_arr.len();
    let parts = struct_arr.into_data_parts();
    let names = parts.struct_fields.names().clone();
    let fields = parts.fields;
    let validity = parts.validity;
    let mut out_fields = Vec::with_capacity(fields.len());
    for field in fields {
        if field.dtype().as_decimal_opt() == Some(&DecimalDType::new(39, 0)) {
            let dec = field.execute::<DecimalArray>(ctx)?;
            let DecimalDataParts {
                validity: col_validity,
                values_type,
                values,
                ..
            } = dec.into_data_parts();
            let valid_mask = col_validity.execute_mask(struct_len, ctx)?;
            let buf: Buffer<i128> = if values_type == DecimalType::I128 {
                let buf = Buffer::<i128>::from_byte_buffer(values.into_host_sync());
                for (i, &v) in buf.as_slice().iter().enumerate() {
                    if i >= base_offset
                        && i < slice_end
                        && valid_mask.value(i)
                        && !(-DEC38_MAX..=DEC38_MAX).contains(&v)
                    {
                        vortex_bail!("wide integer sum {v} exceeds DuckDB DECIMAL(38, 0) range");
                    }
                }
                buf
            } else {
                match_each_decimal_value_type!(values_type, |D| {
                    let src = Buffer::<D>::from_byte_buffer(values.into_host_sync());
                    let mut out = Vec::with_capacity(src.len());
                    for (i, &raw) in src.as_slice().iter().enumerate() {
                        if i < base_offset || i >= slice_end || !valid_mask.value(i) {
                            out.push(0i128);
                            continue;
                        }
                        let v = <i128 as ::vortex::dtype::BigCast>::from(raw)
                            .ok_or_else(|| vortex_err!("wide integer sum exceeds i128 range"))?;
                        if !(-DEC38_MAX..=DEC38_MAX).contains(&v) {
                            vortex_bail!(
                                "wide integer sum {v} exceeds DuckDB DECIMAL(38, 0) range"
                            );
                        }
                        out.push(v);
                    }
                    Buffer::from(out)
                })
            };
            let narrowed = DecimalArray::new(buf, target, col_validity, ctx);
            out_fields.push(narrowed.into_array());
        } else {
            out_fields.push(field);
        }
    }
    let out_struct = StructArray::try_new(names, out_fields, struct_len, validity)?.into_array();
    if base_offset == 0 && len == struct_len {
        Ok(out_struct)
    } else {
        Ok(SliceArray::try_new(out_struct, base_offset..slice_end)?.into_array())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ::vortex::array::validity::Validity;
    use ::vortex::dtype::{FieldNames, i256};

    #[test]
    fn narrow_dec39_to_dec38_ignores_null_garbage_and_preserves_slice() -> VortexResult<()> {
        let mut ctx = crate::SESSION.create_execution_ctx();
        let dec39 = DecimalDType::new(39, 0);
        // Slot 0 is outside the 1..4 slice (and carries a value > DEC38_MAX);
        // slot 2 is NULL inside the slice (and carries out-of-range i256::MAX garbage).
        let validity = Validity::from_iter([true, true, false, true]);
        const OVER_DEC38: i128 = 100_000_000_000_000_000_000_000_000_000_000_000_000;

        // I256 with out-of-range garbage in the NULL slot and outside the slice.
        let i256_col = DecimalArray::new(
            Buffer::from(vec![
                i256::from_i128(OVER_DEC38),
                i256::from_i128(100),
                i256::MAX,
                i256::from_i128(-5),
            ]),
            dec39,
            validity,
            &mut ctx,
        )
        .into_array();

        let table = StructArray::try_new(
            FieldNames::from(["s256"]),
            vec![i256_col],
            4,
            Validity::NonNullable,
        )?
        .into_array();
        let sliced = SliceArray::try_new(table, 1..4)?.into_array();

        let narrowed = narrow_dec39_to_dec38(sliced, &mut ctx)?;
        assert!(narrowed.as_opt::<Slice>().is_some());
        let struct_arr = narrowed.execute::<StructArray>(&mut ctx)?;
        assert_eq!(struct_arr.len(), 3);
        let parts = struct_arr.into_data_parts();

        let field = &parts.fields[0];
        assert_eq!(
            field.dtype().as_decimal_opt(),
            Some(&DecimalDType::new(38, 0))
        );
        let dec = field.clone().execute::<DecimalArray>(&mut ctx)?;
        let dec_parts = dec.into_data_parts();
        let mask = dec_parts.validity.execute_mask(3, &mut ctx)?;
        assert!(mask.value(0));
        assert!(!mask.value(1));
        assert!(mask.value(2));
        let vals = Buffer::<i128>::from_byte_buffer(dec_parts.values.into_host_sync());
        assert_eq!(vals.as_slice(), &[100i128, 0, -5]);
        Ok(())
    }
}
