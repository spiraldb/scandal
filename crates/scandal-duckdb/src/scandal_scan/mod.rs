//! ScanDAL table functions for DuckDB: one generic [`ScandalScan`] parameterized by a
//! [`TableOpener`] that turns a path into a ScanDAL [`Plan`].
//!
//! [`register_scandal_functions`] registers `scandal_parquet`, `scandal_vortex` and
//! `scandal_duckdb`; [`register_scandal_scan`] registers any other opener. Each function takes the
//! path, the opener's extra positional arguments, and the named parameters `filter` (a
//! conjunction of simple comparisons, pushed into the scan) and `row_limit`.
//!
//! Batches are exported straight into DuckDB vectors by the crate's
//! [`ArrayExporter`](crate::exporter::ArrayExporter), which keeps dictionary, constant, run-end,
//! sequence and zero-copy string-view encodings, with no Arrow intermediates and no per-chunk
//! global locks.

mod c_api;
mod filter;
mod http_driver;
mod local;
mod opener;
mod prefetch;
mod runtime;

use std::marker::PhantomData;
use std::sync::Arc;

use scandal::compile::Blueprint;
use scandal::io::{IoScope, ObjectId, ObjectIdentity};
use scandal::plan::{ColMask, Plan};
use scandal::scan::{OrderMode, Scan};
use vortex_array::dtype::{DType, Nullability, PType, StructFields};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_expr::{get_item, pack, root};

use self::c_api::{BindInfo, InitInfo, TableFunction, register_table_function};
use self::filter::ParsedFilterClause;
pub use self::local::LocalScanState;
pub use self::opener::{
    DuckDbTableOpener, OpenedTable, ParquetOpener, TableBacking, TableOpener, VortexOpener,
};
pub use self::runtime::{
    DuckDbMemoryAccountant, clear_runtime_caches, runtime_block_cache_stats, shared_accountant,
    shared_runtime,
};
use self::runtime::{MAX_DUCKDB_SCAN_THREADS, shared_session};
use crate::duckdb::{ConnectionRef, DataChunkRef, LogicalType};

/// Rows per DuckDB worker thread when sizing a scan's parallelism.
const ROWS_PER_DUCKDB_THREAD: u64 = 122_880;

/// Registers `scandal_parquet(path)`, `scandal_vortex(path)` and `scandal_duckdb(path, table)`.
pub fn register_scandal_functions(conn: &ConnectionRef) -> VortexResult<()> {
    register_scandal_scan::<ParquetOpener>(conn, "scandal_parquet")?;
    register_scandal_scan::<VortexOpener>(conn, "scandal_vortex")?;
    register_scandal_scan::<DuckDbTableOpener>(conn, "scandal_duckdb")?;
    Ok(())
}

/// Registers a ScanDAL table function named `name` that opens its source with `O`.
pub fn register_scandal_scan<O: TableOpener>(conn: &ConnectionRef, name: &str) -> VortexResult<()> {
    register_table_function::<ScandalScan<O>>(conn, name)
}

/// The generic ScanDAL table function: bind opens the table with `O`, init compiles the
/// projection and filter into a [`Blueprint`] and opens one shared [`Scan`], and each DuckDB
/// thread drains its own worker.
pub struct ScandalScan<O>(PhantomData<O>);

/// Bind data shared immutably across DuckDB worker threads.
pub struct ScandalBindData {
    backing: TableBacking,
    file_len: u64,
    identity: ObjectIdentity,
    object_id: ObjectId,
    plan: Arc<Plan>,
    filter_clauses: Vec<ParsedFilterClause>,
    row_limit: Option<u64>,
}

/// Global init data shared immutably across DuckDB worker threads.
pub struct ScandalInitData {
    scan: Arc<Scan>,
    /// Keeps a remote scan's announced reads alive until the scan ends.
    announce_scope: Option<IoScope>,
    count_only: bool,
}

impl Drop for ScandalInitData {
    fn drop(&mut self) {
        self.scan.cancel();
        drop(self.announce_scope.take());
    }
}

fn varchar_logical_type() -> VortexResult<LogicalType> {
    LogicalType::try_from(&DType::Utf8(Nullability::NonNullable))
}

impl<O: TableOpener> TableFunction for ScandalScan<O> {
    type BindData = ScandalBindData;
    type InitData = ScandalInitData;
    type LocalInitData = LocalScanState;

    fn parameters() -> VortexResult<Vec<LogicalType>> {
        (0..=O::ARGUMENTS.len())
            .map(|_| varchar_logical_type())
            .collect()
    }

    fn named_parameters() -> VortexResult<Vec<(&'static str, LogicalType)>> {
        Ok(vec![
            ("filter", varchar_logical_type()?),
            (
                "row_limit",
                LogicalType::try_from(&DType::Primitive(PType::U64, Nullability::NonNullable))?,
            ),
        ])
    }

    fn bind(info: &BindInfo) -> VortexResult<Self::BindData> {
        let path = info.parameter_string(0)?;
        let args = (1..=O::ARGUMENTS.len() as u64)
            .map(|idx| info.parameter_string(idx))
            .collect::<VortexResult<Vec<_>>>()?;
        ScandalBindData::bind(info, O::open(&path, &args)?)
    }

    fn init(info: &InitInfo, bind: &Self::BindData) -> VortexResult<Self::InitData> {
        bind.init_scan::<O>(info)
    }

    fn local_init(_info: &InitInfo, _bind: &Self::BindData) -> VortexResult<Self::LocalInitData> {
        Ok(LocalScanState::new())
    }

    fn func(
        init: &Self::InitData,
        local: &mut Self::LocalInitData,
        output: &mut DataChunkRef,
    ) -> VortexResult<()> {
        local.poll_chunk(init, output)
    }
}

impl ScandalBindData {
    /// Declares the table's columns and cardinality to DuckDB and parses the named parameters.
    fn bind(info: &BindInfo, table: OpenedTable) -> VortexResult<Self> {
        let root_dtype = table.plan.dtype();
        let DType::Struct(struct_fields, _) = root_dtype else {
            vortex_bail!("expected Struct root DType for table plan, got {root_dtype:?}");
        };
        for (name, field_dtype) in struct_fields.names().iter().zip(struct_fields.fields()) {
            let logical = LogicalType::try_from(&field_dtype)?;
            info.add_result_column(name.as_ref(), &logical)?;
        }

        let filter_clauses = match info.named_parameter_string("filter")?.as_deref() {
            Some(s) if !s.trim().is_empty() => ParsedFilterClause::parse_all(s, root_dtype)?,
            _ => Vec::new(),
        };
        let row_limit = info.named_parameter_u64("row_limit")?;
        let row_count = table.plan.row_count();
        info.set_cardinality(
            row_limit.map_or(row_count, |limit| row_count.min(limit)),
            filter_clauses.is_empty() && row_limit.is_none(),
        );

        Ok(Self {
            backing: table.backing,
            file_len: table.file_len,
            identity: table.identity,
            object_id: table.object_id,
            plan: table.plan,
            filter_clauses,
            row_limit,
        })
    }

    /// Compiles DuckDB's projection and the bound filter, attaches an I/O driver for the
    /// table's object, stages remote reads, and opens the shared scan.
    fn init_scan<O: TableOpener>(&self, info: &InitInfo) -> VortexResult<ScandalInitData> {
        let columns = self.projected_columns(info)?;
        let count_only = columns.is_empty();
        let blueprint = Arc::new(self.compile_blueprint(&columns)?);
        let runtime = shared_runtime();

        let registered = runtime.register_custom_object(
            self.backing.scan_spec(self.identity.clone(), self.file_len),
            self.backing.driver(self.object_id, self.file_len),
        );
        if registered != self.object_id {
            vortex_bail!(
                "ObjectId mismatch on cached Plan: expected {:?}, got {registered:?}",
                self.object_id
            );
        }

        let announce_scope = match self.backing {
            TableBacking::Local(_) => None,
            TableBacking::Http(_) => {
                let scheduler = runtime.scheduler();
                let scope = scheduler.scope();
                let mut session = scheduler.session(&scope);
                if O::stage_remote_reads(&self.plan, &blueprint, scheduler, &mut session, &scope)?
                    > 0
                {
                    runtime.pump().kick();
                }
                Some(scope)
            }
        };

        let desired_threads = self
            .plan
            .row_count()
            .div_ceil(ROWS_PER_DUCKDB_THREAD)
            .clamp(1, MAX_DUCKDB_SCAN_THREADS as u64);
        let mut scan = runtime
            .open_scan(Arc::clone(&self.plan), blueprint, OrderMode::Unordered)
            .with_session(shared_session().clone())
            .with_expected_workers(usize::try_from(desired_threads).unwrap_or(1));
        if let Some(limit) = self.row_limit {
            scan = scan.with_row_limit(limit);
        }
        info.set_max_threads(desired_threads);

        Ok(ScandalInitData {
            scan: Arc::new(scan),
            announce_scope,
            count_only,
        })
    }

    /// The table fields DuckDB asked for, in its order, without virtual columns such as
    /// `COLUMN_IDENTIFIER_ROW_ID` (`u64::MAX`).
    fn projected_columns(&self, info: &InitInfo) -> VortexResult<Vec<usize>> {
        let nfields = self.struct_fields()?.nfields();
        Ok(info
            .column_indices()
            .into_iter()
            .filter_map(|i| usize::try_from(i).ok().filter(|&idx| idx < nfields))
            .collect())
    }

    fn struct_fields(&self) -> VortexResult<&StructFields> {
        let root_dtype = self.plan.dtype();
        root_dtype.as_struct_fields_opt().ok_or_else(|| {
            vortex_err!("expected Struct root DType for table plan, got {root_dtype:?}")
        })
    }

    /// The blueprint for `col_indices`, emitted in that order so the exporter writes chunk
    /// columns `0..n` with no remapping.
    fn compile_blueprint(&self, col_indices: &[usize]) -> VortexResult<Blueprint> {
        let root_dtype = self.plan.dtype();
        let struct_fields = self.struct_fields()?;
        let nfields = struct_fields.nfields();
        let bound_filter = ParsedFilterClause::bind_all(&self.filter_clauses, root_dtype)?;

        if col_indices.is_empty() {
            return Blueprint::compile(root_dtype, bound_filter, ColMask::from_indices(Vec::new()));
        }
        if col_indices.len() == nfields && col_indices.iter().enumerate().all(|(p, &i)| p == i) {
            return Ok(Blueprint::project_all(root_dtype, bound_filter));
        }
        let pack_fields = col_indices
            .iter()
            .enumerate()
            .map(|(pos, &field_idx)| {
                let name = struct_fields
                    .field_name(field_idx)
                    .ok_or_else(|| vortex_err!("column index {field_idx} out of bounds"))?;
                Ok((format!("c_{pos}"), get_item(name.clone(), root())))
            })
            .collect::<VortexResult<Vec<_>>>()?;
        let proj_expr = pack(pack_fields, Nullability::NonNullable).bind(root_dtype)?;
        Ok(Blueprint::compile_project(bound_filter, proj_expr))
    }
}
