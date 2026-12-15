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

use ::vortex::scan::selection::Selection;
use scandal::operator::scan::ScanOrder;
use scandal::plan::{Emit, FieldId};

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
const BASE_ROWS_PER_THREAD: u64 = 131_072;
/// Floor on rows per thread so small dimension tables (SF=1, SF=10, TPC-DS) are never over-split.
const MIN_ROWS_PER_THREAD: u64 = 32_768;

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
    let max_threads = rows
        .div_ceil(rows_per_thread)
        .max(table.file_count())
        .min(global.max_threads.max(1) as u64)
        .max(1);
    let expected_workers = usize::try_from(max_threads)
        .unwrap_or(usize::MAX)
        .min(global.max_threads)
        .max(1);

    ensure_whole_files(&global)?;
    let mut request = global.scan_request(expected_workers, table.bind.is_remote);
    // DuckDB can hash and group dictionary vectors without expanding every string.
    // Use input ordinals even when the projection reorders or omits fields.
    if matches!(request.emit(), Emit::Project(_))
        && let Some(fields) = table.bind.dtype.as_struct_fields_opt()
    {
        request.hints.dict_cols = output
            .iter()
            .filter_map(|&id| usize::try_from(id).ok())
            .filter(|&id| {
                fields
                    .field_by_index(id)
                    .is_some_and(|dtype| dtype.is_utf8())
            })
            .map(FieldId)
            .collect();
    }
    let scheduler = Arc::clone(io.scheduler());
    let registered = plan
        .objects
        .iter()
        .cloned()
        .map(|spec| io.register_object(spec))
        .collect();
    let mut builder = match &plan.root {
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
    if let Some(binding) = &plan.binding {
        builder = builder.with_object_binding(Arc::clone(binding));
    }
    let mut builder = builder.with_session(table.bind.session.clone());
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

/// Fails unless the request scans whole files: the table-scan functions advertise no
/// `file_row_number` column, so no per-file row filter should arrive.
fn ensure_whole_files(global: &GlobalState) -> VortexResult<()> {
    if global.filter.row_range.is_some() || !matches!(global.filter.row_selection, Selection::All) {
        vortex_bail!("table scans do not support file row filters");
    }
    Ok(())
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
        return match global.scan.next_array(worker, waiting) {
            Polled::Ready(Some(res)) => {
                drop(res?);
                Ok(ReaderScan::HaveMoreOutput)
            }
            Polled::Blocked(wait) => Ok(ReaderScan::Blocked(wait)),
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
                if global.scan.is_drained()? && finalize_scan(&global.global, chunk)? {
                    Ok(ReaderScan::HaveMoreOutput)
                } else {
                    Ok(ReaderScan::Finished)
                }
            }
        };
    }

    if local.exporter.is_none() {
        if local.cache.len() > MAX_CACHED_CONVERSIONS {
            local.cache.clear();
        }
        let array = match global.scan.next_array(worker, waiting) {
            Polled::Ready(None) => {
                local.worker = None;
                if let Some(cleanup) = global.cleanup {
                    cleanup();
                }
                return Ok(ReaderScan::Finished);
            }
            Polled::Ready(Some(res)) => {
                let array = res?;
                if array.is_empty() {
                    return Ok(ReaderScan::HaveMoreOutput);
                }
                array
            }
            Polled::Blocked(wait) => return Ok(ReaderScan::Blocked(wait)),
        };
        let mut ctx = local
            .ctx
            .take()
            .unwrap_or_else(|| global.session.create_execution_ctx());
        let array = convert_result(array, &mut ctx)?;
        local.exporter = Some(ArrayExporter::try_new(&array, &local.cache, ctx)?);
    }

    let exporter = local.exporter.as_mut().vortex_expect("no exporter");
    let has_more_data = exporter.export(chunk, global.global.file_row_number_column_pos)?;
    if !has_more_data && let Some(exporter) = local.exporter.take() {
        local.ctx = Some(exporter.into_ctx());
    }
    Ok(ReaderScan::HaveMoreOutput)
}
