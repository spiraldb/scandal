// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! `vortex_table_scan`: one sans-IO Scan v3 (`scandal`) over a set of files, scanning the
//! whole table cooperatively through DuckDB's `FileSystem` and async task pool.
//!
//! `read_vortex` uses DuckDB's multi-file reader (one file scan at a time). Here all files form
//! a single `Plan::Concat` of lazy [`VortexLazyTableFile`](scandal_vortex::VortexLazyTableFile)
//! nodes inside one `Scan`: binding reads only the first file's footer, and every DuckDB thread
//! runs one `Worker` across the whole scan, lazily opening footers on DuckDB's async pool and
//! stealing chunks across files.

use std::sync::Arc;

use vortex::array::VortexSessionExecute as _;
use vortex::error::VortexExpect;
use vortex::error::VortexResult;
use vortex::error::vortex_err;
use vortex::file::Footer;
use vortex_utils::aliases::dash_map::DashMap;

use crate::SESSION;
use crate::duckdb::BindResultRef;
use crate::duckdb::DataChunkRef;
use crate::duckdb::TableInitInput;
use crate::exporter::ArrayExporter;
use crate::exporter::ConversionCache;
use crate::file_reader::ReaderScan;
use crate::file_reader::reader_bind;
use crate::file_reader::reader_open;
use crate::native_io::Polled;
use crate::native_io::Waiting;
use crate::scan_v3::V3TableScan;
use crate::scan_v3::V3TableWorker;
use crate::scan_v3::is_remote_path;
use crate::table_function::BindState;
use crate::table_function::GlobalState;
use crate::table_function::convert_result;
use crate::table_function::init_global_with_scan_v3;

/// Rows DuckDB gives one thread, for the thread count of a scan of lazily-opened files.
const ROWS_PER_THREAD: u64 = 122_880;

/// Maximum conversions a long-lived cross-file worker keeps cached between batches.
const MAX_CACHED_CONVERSIONS: usize = 256;

/// The bind state of `vortex_table_scan`: shared pushdowns/columns plus the file list.
#[derive(Clone)]
pub(crate) struct TableBindState {
    pub bind: BindState,
    /// The table's files as DuckDB names them, in table order.
    paths: Vec<Arc<str>>,
    /// Footers discovered by previous or concurrent executions of this bound table.
    footer_cache: Arc<DashMap<Arc<str>, Footer>>,
}

impl TableBindState {
    /// Number of files in the table.
    pub(crate) fn file_count(&self) -> u64 {
        self.paths.len() as u64
    }
}

/// Binds a table scan over `paths`, reading only the first file's footer to establish the schema.
pub(crate) fn table_scan_bind(
    paths: Vec<String>,
    result: &mut BindResultRef,
) -> VortexResult<TableBindState> {
    let first_path = paths
        .first()
        .ok_or_else(|| vortex_err!("vortex_table_scan has no files to scan"))?
        .clone();
    let first = reader_open(&first_path)?;
    let mut bind = reader_bind(&first, result)?;
    bind.is_remote |= paths.iter().any(|p| is_remote_path(p));
    Ok(TableBindState {
        bind,
        paths: paths.into_iter().map(Arc::from).collect(),
        footer_cache: Arc::new(DashMap::default()),
    })
}

/// The global state of a `vortex_table_scan`: one shared Scan v3 across every file.
pub(crate) struct TableGlobalState {
    global: GlobalState,
    scan: V3TableScan,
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

/// Initializes one table-wide Scan v3 using DuckDB's `FileSystem` and compiled `VortexQueryPlan`.
/// Opens no uncached files eagerly.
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
    let query_plan = Arc::clone(
        global
            .v3_query_plan
            .as_ref()
            .vortex_expect("table scan missing v3_query_plan"),
    );
    let rows = table
        .bind
        .first_file_row_count
        .saturating_mul(table.file_count());
    let max_threads = rows
        .div_ceil(ROWS_PER_THREAD)
        .max(table.file_count())
        .max(1);
    let expected_workers = usize::try_from(max_threads)
        .unwrap_or(usize::MAX)
        .min(global.max_threads)
        .max(1);
    let scan = V3TableScan::open(
        &table.paths,
        table.bind.dtype.clone(),
        io,
        query_plan,
        global.filter.row_range.clone(),
        &global.filter.row_selection,
        &table.footer_cache,
        expected_workers,
    );
    Ok(TableGlobalState {
        global,
        scan,
        max_threads,
    })
}

/// Per-thread state for `vortex_table_scan`: one Scan v3 [`V3TableWorker`] kept across files.
pub(crate) struct TableLocalState {
    worker: V3TableWorker,
    exporter: Option<ArrayExporter>,
    cache: ConversionCache,
}

/// Creates a per-thread worker attached to the table-wide scan. Performs no I/O.
pub(crate) fn table_scan_init_local(global: &TableGlobalState) -> TableLocalState {
    TableLocalState {
        worker: global.scan.worker(),
        exporter: None,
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
    if local.exporter.is_none() {
        if local.cache.len() > MAX_CACHED_CONVERSIONS {
            local.cache.clear();
        }
        let array = match global.scan.next_array(&mut local.worker, waiting) {
            Polled::Ready(None) => return Ok(ReaderScan::Finished),
            Polled::Ready(Some(res)) => {
                let array = res?;
                if array.is_empty() {
                    return Ok(ReaderScan::HaveMoreOutput);
                }
                array
            }
            Polled::Blocked(wait) => return Ok(ReaderScan::Blocked(wait)),
        };
        let mut ctx = SESSION.create_execution_ctx();
        let array = convert_result(array, &mut ctx)?;
        local.exporter = Some(ArrayExporter::try_new(&array, &local.cache, ctx)?);
    }

    let exporter = local.exporter.as_mut().vortex_expect("no exporter");
    let has_more_data = exporter.export(chunk, global.global.file_row_number_column_pos)?;
    if !has_more_data {
        local.exporter = None;
    }
    Ok(ReaderScan::HaveMoreOutput)
}
