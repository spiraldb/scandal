// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Table-scan functions: one sans-IO Scan v3 (`scandal`) over a set of files, scanning the whole
//! table cooperatively through DuckDB's `FileSystem` and async task pool.
//!
//! `read_vortex` uses DuckDB's multi-file reader (one file scan at a time). Here all files form a
//! single `Plan::Concat` of lazy per-file nodes inside one `Scan`: binding reads only the first
//! file's metadata, and every DuckDB thread runs one `ScanWorker` across the whole scan, opening files
//! on DuckDB's async pool and stealing chunks across files. Every file is opened and planned
//! through the [`FileFormat`](scandal::format::FileFormat) its function's
//! [`TableFormat`](crate::formats::TableFormat) names.

mod cache;
mod files;

use std::sync::Arc;

use ::vortex::array::ExecutionCtx;
use ::vortex::array::VortexSessionExecute as _;
use ::vortex::error::VortexExpect;
use ::vortex::error::VortexResult;
use ::vortex::error::vortex_bail;
use ::vortex::error::vortex_err;
use ::vortex::scan::selection::Selection;
use scandal::io::IoScheduler;
use scandal::operator::scan::ScanOrder;

pub(crate) use self::files::TableFiles;
pub(crate) use self::files::file_spec;
use crate::SESSION;
use crate::cpp;
use crate::duckdb::BindResultRef;
use crate::duckdb::DataChunkRef;
use crate::duckdb::TableInitInput;
use crate::exporter::ArrayExporter;
use crate::exporter::ConversionCache;
use crate::file_reader::ReaderScan;
use crate::formats::FormatRef;
use crate::native_io::DuckDbFileSystem;
use crate::native_io::DuckDbIo;
use crate::native_io::Polled;
use crate::native_io::Waiting;
use crate::scan_v3::ScandalTableScan;
use crate::scan_v3::ScandalWorker;
use crate::scan_v3::default_io_limits;
use crate::scan_v3::is_remote_path;
use crate::table_function::BindState;
use crate::table_function::GlobalState;
use crate::table_function::convert_result;
use crate::table_function::finalize_scan;
use crate::table_function::init_global_with_scan_v3;

/// Base rows per thread for narrow scans; scaled down by projected column count for wide scans.
const BASE_ROWS_PER_THREAD: u64 = 131_072;
/// Floor on rows per thread so small dimension tables (SF=1, SF=10, TPC-DS) are never over-split.
const MIN_ROWS_PER_THREAD: u64 = 32_768;

/// Maximum conversions a long-lived cross-file worker keeps cached between batches.
const MAX_CACHED_CONVERSIONS: usize = 256;

/// The bind state of a table scan: shared pushdowns/columns, the file list and the bound format.
#[derive(Clone)]
pub(crate) struct TableBindState {
    pub bind: BindState,
    /// The table's files as DuckDB names them, in table order.
    paths: Vec<Arc<str>>,
    /// The table's files, bound to the first one's type.
    table: Arc<TableFiles>,
}

impl TableBindState {
    /// Number of files in the table.
    pub(crate) fn file_count(&self) -> u64 {
        self.paths.len() as u64
    }
}

/// Binds a table scan of `format` over `paths`, reading only the first file's metadata, through
/// the binding request's `FileSystem`.
pub(crate) fn table_scan_bind(
    format: FormatRef,
    client_context: cpp::duckdb_client_context,
    paths: Vec<String>,
    args: Vec<String>,
    result: &mut BindResultRef,
) -> VortexResult<TableBindState> {
    let first_path = paths
        .first()
        .ok_or_else(|| vortex_err!("a table scan needs at least one file"))?;
    let is_remote = paths.iter().any(|path| is_remote_path(path));
    // SAFETY: bind reads every byte it needs before returning, while DuckDB holds the context.
    let reader = unsafe { DuckDbFileSystem::new(client_context) };
    let io = DuckDbIo::new(
        Arc::new(IoScheduler::new(default_io_limits(is_remote), None)),
        Arc::new(reader),
    );
    let file_format = format.file_format(&args, is_remote)?;
    // Each registration lives for the process lifetime. Its address distinguishes custom
    // readers with the same name but different configuration, such as two DuckDB tables.
    let reader = Arc::from(format!("{format:p}:{args:?}"));
    let table = TableFiles::bind(file_format, reader, first_path, &io)?;
    let bind = BindState::from_dtype(
        table.dtype().clone(),
        table.first_file_rows(),
        is_remote,
        result,
    )?;
    Ok(TableBindState {
        bind,
        paths: paths.into_iter().map(Arc::from).collect(),
        table: Arc::new(table),
    })
}

/// The global state of a table scan: one shared Scan v3 across every file.
pub(crate) struct TableGlobalState {
    global: GlobalState,
    scan: ScandalTableScan,
    max_threads: u64,
}

impl TableGlobalState {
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
    let global = init_global_with_scan_v3(init_input, true)?;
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
        .first_file_row_count
        .saturating_mul(table.file_count());
    let projected_dtype = match base.emit() {
        scandal::plan::Emit::Project(expr) => expr.dtype(),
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
    let request = global.scan_request(expected_workers, table.bind.is_remote);
    // Registration: each file's object maps to the file on DuckDB's `FileSystem` for the scan.
    let registered = table
        .paths
        .iter()
        .map(|path| io.register_object(file_spec(path)))
        .collect();
    let snapshot = table.table.snapshot(&table.paths)?;
    let prepared = snapshot.prepare(request, ScanOrder::Unordered)?;
    let mut builder = prepared
        .builder(Arc::clone(io.scheduler()))
        .with_file_metadata_sink(Arc::<TableFiles>::clone(&table.table))
        .with_session(SESSION.clone());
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
        ctx: Some(SESSION.create_execution_ctx()),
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
            .unwrap_or_else(|| SESSION.create_execution_ctx());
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
