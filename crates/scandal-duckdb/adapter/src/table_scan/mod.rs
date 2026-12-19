// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! One cooperative DuckDB scan over a supplied physical plan or a lazily opened directory.

mod files;
mod statistics;

use std::sync::Arc;

use ::vortex::array::ExecutionCtx;
use ::vortex::array::VortexSessionExecute as _;
use ::vortex::error::VortexExpect;
use ::vortex::error::VortexResult;
use ::vortex::error::vortex_bail;
use ::vortex::error::vortex_err;

use crate::scan_request::FileRows;
use ::vortex::scan::selection::Selection;
use scandal::operator::scan::ScanOrder;
use scandal::plan::{Emit, Plan, RowRestriction};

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
use crate::native_io::ReaderScan;
use crate::registration::{Root, Source};
use crate::table_function::Cardinality;
use crate::{BindInput, PlanBinding, TableScan};
use scandal::operator::scan::Scan;
use vortex::session::VortexSession;

use crate::native_io::Polled;
use crate::native_io::Waiting;
use crate::scan_v3::ScandalTableScan;
use crate::scan_v3::ScandalWorker;
use crate::scan_v3::is_remote_path;
use crate::table_function::BindState;
use crate::table_function::GlobalState;
use crate::table_function::convert_result;
use crate::table_function::finalize_scan;
use crate::table_function::init_scan_with_projection;

/// Base rows per thread for narrow scans; scaled down by projected column count for wide scans.
/// Kept modest because DuckDB's `MaxThreads()` caps the entire downstream pipeline
/// (joins, aggregates, filters), not only scan I/O.
const BASE_ROWS_PER_THREAD: u64 = 32_768;
/// Floor on rows per thread so tiny dimension tables stay single-threaded while
/// 100K-200K tables still fan out across workers.
const MIN_ROWS_PER_THREAD: u64 = 16_384;

/// Maximum conversions a long-lived cross-file worker keeps cached between batches.
const MAX_CACHED_CONVERSIONS: usize = 256;

enum BoundSource {
    Plan(PlanBinding),
    Files(BoundFiles),
}

#[derive(Clone)]
pub(crate) struct TableBindState {
    pub bind: BindState,
    source: Arc<BoundSource>,
    file_count: u64,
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
    let (source, dtype, rows, is_remote) = match &registration.source {
        Source::Files { bind, .. } => {
            let reader = bind(input)?;
            let (files, dtype, rows) = BoundFiles::bind(
                reader,
                &paths,
                &args,
                client_context,
                registration,
                remote,
                allow_statistics,
            )?;
            (BoundSource::Files(files), dtype, rows, remote)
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
            (BoundSource::Plan(plan), dtype, rows, remote)
        }
    };
    let bind = BindState::from_dtype(dtype, rows, session.clone(), is_remote, result)?;
    Ok(TableBindState {
        bind,
        source: Arc::new(source),
        file_count: paths.len() as u64,
        cleanup: registration.cleanup,
    })
}

/// The global state of a table scan: one shared Scan v3 across every file.
pub(crate) struct TableGlobalState {
    global: GlobalState,
    scan: ScandalTableScan,
    max_threads: u64,
    session: VortexSession,
    cleanup: Option<fn()>,
}

impl TableGlobalState {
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

/// Initializes one table-wide Scan v3 over a lazy plan per file, on DuckDB's `FileSystem`.
/// Opens no file eagerly.
pub(crate) fn table_scan_init_global(
    table: &TableBindState,
    init_input: &TableInitInput,
    output_limit: Option<u64>,
    estimated_matches: u64,
) -> VortexResult<TableGlobalState> {
    let file_plan;
    let plan = match table.source.as_ref() {
        BoundSource::Plan(plan) => plan,
        BoundSource::Files(files) => {
            file_plan = files.plan(
                init_input.client_context(),
                table.bind.dtype.clone(),
                table.bind.first_cardinality.rows(),
            )?;
            &file_plan
        }
    };
    let reader = plan.reader.clone();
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
    let metadata_only = base.emit().is_scalar_aggregate()
        && global.filter.filter.is_none()
        && table.snapshot().is_some_and(|node| {
            base.for_expansion(&table.bind.session)
                .can_answer_from_metadata(node)
        });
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
    let registered = plan
        .objects
        .iter()
        .cloned()
        .map(|spec| io.register_object(spec))
        .collect();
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
    let scan = ScandalTableScan::new(builder.start(), registered, io);
    Ok(TableGlobalState {
        global,
        scan,
        max_threads,
        session: table.bind.session.clone(),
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
        FileRows::Some(set) => Arc::new(Plan::Selected {
            data: Arc::clone(root),
            restriction: RowRestriction::Include(set),
        }),
    })
}

/// Per-thread state for a table scan: one Scan v3 [`ScandalWorker`] kept across files.
pub(crate) struct TableLocalState {
    worker: Option<ScandalWorker>,
    exporter: Option<ArrayExporter>,
    ctx: Option<ExecutionCtx>,
    cache: ConversionCache,
}

/// Creates a per-thread worker attached to the table-wide scan. Performs no I/O.
pub(crate) fn table_scan_init_local(global: &TableGlobalState) -> TableLocalState {
    TableLocalState {
        worker: Some(global.scan.worker()),
        exporter: None,
        ctx: Some(global.session.create_execution_ctx()),
        cache: ConversionCache::default(),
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
                    if let Some(cleanup) = global.cleanup {
                        cleanup();
                    }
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
        local.cache.trim(MAX_CACHED_CONVERSIONS);
        let array = loop {
            match global.scan.next_array(worker, waiting) {
                Polled::Ready(None) => {
                    local.worker = None;
                    if let Some(cleanup) = global.cleanup {
                        cleanup();
                    }
                    return Ok(ReaderScan::Finished);
                }
                Polled::Ready(Some(res)) => {
                    let array = res?;
                    if !array.is_empty() {
                        break array;
                    }
                }
                Polled::Blocked(wait) => return Ok(ReaderScan::Blocked(wait)),
            }
        };
        let mut ctx = local
            .ctx
            .take()
            .unwrap_or_else(|| global.session.create_execution_ctx());
        let array = convert_result(array, &mut ctx)?;
        local.exporter = Some(ArrayExporter::try_new(&array, &local.cache, ctx)?);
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
