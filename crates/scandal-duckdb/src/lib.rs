//! DuckDB table function integration (`scandal_parquet`, `scandal_vortex`) for `scandal`.

use std::error::Error;
use std::fs::File;
use std::sync::Arc;

use arrow_array::types::{
    Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type,
    UInt32Type, UInt64Type,
};
use arrow_array::{
    Array, ArrowPrimitiveType, BooleanArray, Date32Array, LargeStringArray, PrimitiveArray,
    RecordBatch, StringArray, StringViewArray,
};
use arrow_schema::{DataType, SchemaRef};
use duckdb::Connection;
use duckdb::core::{DataChunkHandle, Inserter, LogicalTypeHandle, LogicalTypeId};
use duckdb::vtab::{BindInfo, InitInfo, TableFunctionInfo, VTab};
use parking_lot::Mutex;
use scandal::budget::SegmentBudget;
use scandal::compile::Blueprint;
use scandal::host::{HostIoDriver, LocalFileDriver, SyncPullScanner};
use scandal::io::{IoLimits, IoScheduler, ObjectIdentity, ObjectSpec};
use scandal::kernel::CoalesceConfig;
use scandal::plan::{
    BoundExpression, ColMask, CompareOperator, FieldId, FloatOrder, Plan, ScalarCompareMode, bound,
};
use scandal::scan::{OrderMode, Scan};
use scandal_parquet::ParquetPlanBuilder;
use scandal_vortex::VortexPlanBuilder;
use vortex_arrow::ArrowSessionExt;
use vortex_file::OpenOptionsSessionExt;
use vortex_session::VortexSession;

/// Register `scandal_parquet` and `scandal_vortex` table functions on `conn`.
pub fn register_scandal_functions(conn: &Connection) -> duckdb::Result<()> {
    conn.register_table_function::<ScandalParquetVTab>("scandal_parquet")?;
    conn.register_table_function::<ScandalVortexVTab>("scandal_vortex")?;
    Ok(())
}

#[derive(Clone, Debug)]
struct ParsedFilterClause {
    col_name: String,
    op: CompareOperator,
    raw_lit: vortex_array::scalar::Scalar,
    float_order: FloatOrder,
}

/// Bind data shared across DuckDB worker threads for `scandal_parquet` / `scandal_vortex`.
pub struct ScandalBindData {
    path: String,
    arrow_schema: SchemaRef,
    is_vortex: bool,
    filter_clauses: Vec<ParsedFilterClause>,
}

/// Init data shared across DuckDB worker threads.
pub struct ScandalInitData {
    scan: Arc<Scan>,
    io_driver: Arc<dyn HostIoDriver>,
    proj_schema: SchemaRef,
    /// Maps DuckDB output column index -> index in `RecordBatch` (which is sorted by `FieldId`).
    col_remap: Vec<usize>,
    /// Shared pool of remaining `(RecordBatch, offset)` slices so no batch is ever stranded.
    pending_batches: Mutex<Vec<(RecordBatch, usize)>>,
    /// Pool of reusable `SyncPullScanner` workers.
    scanners: Mutex<Vec<SyncPullScanner>>,
}

/// DuckDB `VTab` for `scandal_parquet(path)`.
pub struct ScandalParquetVTab;

/// DuckDB `VTab` for `scandal_vortex(path)`.
pub struct ScandalVortexVTab;

impl VTab for ScandalParquetVTab {
    type InitData = ScandalInitData;
    type BindData = ScandalBindData;

    fn bind(bind: &BindInfo) -> Result<Self::BindData, Box<dyn Error>> {
        bind_file(bind, false)
    }

    fn init(init: &InitInfo) -> Result<Self::InitData, Box<dyn Error>> {
        init_scan(init)
    }

    fn func(
        func: &TableFunctionInfo<Self>,
        output: &mut DataChunkHandle,
    ) -> Result<(), Box<dyn Error>> {
        let init = func.get_init_data();
        poll_chunk(init, output)
    }

    fn supports_pushdown() -> bool {
        true
    }

    fn parameters() -> Option<Vec<LogicalTypeHandle>> {
        Some(vec![LogicalTypeHandle::from(LogicalTypeId::Varchar)])
    }

    fn named_parameters() -> Option<Vec<(String, LogicalTypeHandle)>> {
        Some(vec![(
            "filter".to_string(),
            LogicalTypeHandle::from(LogicalTypeId::Varchar),
        )])
    }
}

impl VTab for ScandalVortexVTab {
    type InitData = ScandalInitData;
    type BindData = ScandalBindData;

    fn bind(bind: &BindInfo) -> Result<Self::BindData, Box<dyn Error>> {
        bind_file(bind, true)
    }

    fn init(init: &InitInfo) -> Result<Self::InitData, Box<dyn Error>> {
        init_scan(init)
    }

    fn func(
        func: &TableFunctionInfo<Self>,
        output: &mut DataChunkHandle,
    ) -> Result<(), Box<dyn Error>> {
        let init = func.get_init_data();
        poll_chunk(init, output)
    }

    fn supports_pushdown() -> bool {
        true
    }

    fn parameters() -> Option<Vec<LogicalTypeHandle>> {
        Some(vec![LogicalTypeHandle::from(LogicalTypeId::Varchar)])
    }

    fn named_parameters() -> Option<Vec<(String, LogicalTypeHandle)>> {
        Some(vec![(
            "filter".to_string(),
            LogicalTypeHandle::from(LogicalTypeId::Varchar),
        )])
    }
}

fn default_vortex_session() -> VortexSession {
    use vortex::VortexSessionDefault;
    let session = VortexSession::default();
    vortex_file::register_default_encodings(&session);
    session
}

fn bind_file(bind: &BindInfo, is_vortex: bool) -> Result<ScandalBindData, Box<dyn Error>> {
    let path = bind.get_parameter(0).to_string();
    let file = File::open(&path)?;

    let arrow_schema: SchemaRef = if is_vortex {
        use vortex_io::session::RuntimeSessionExt;
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let _guard = rt.enter();
        let session = default_vortex_session().with_tokio();
        let vf = rt.block_on(session.open_options().open_path(&path))?;
        Arc::new(session.arrow().to_arrow_schema(vf.dtype())?)
    } else {
        let meta = parquet::file::metadata::ParquetMetaDataReader::new().parse_and_finish(&file)?;
        let arrow_schema = parquet::arrow::parquet_to_arrow_schema(
            meta.file_metadata().schema_descr(),
            meta.file_metadata().key_value_metadata(),
        )?;
        Arc::new(arrow_schema)
    };

    for field in arrow_schema.fields() {
        let logical = arrow_type_to_duckdb(field.data_type())?;
        bind.add_result_column(field.name(), logical);
    }

    let filter_str = bind.get_named_parameter("filter").map(|v| v.to_string());
    let filter_clauses = match filter_str {
        Some(ref s) if !s.trim().is_empty() => parse_filter_clauses(s, &arrow_schema)?,
        _ => Vec::new(),
    };

    Ok(ScandalBindData {
        path,
        arrow_schema,
        is_vortex,
        filter_clauses,
    })
}

fn init_scan(init: &InitInfo) -> Result<ScandalInitData, Box<dyn Error>> {
    let bind_ptr = init.get_bind_data::<ScandalBindData>();
    // SAFETY: DuckDB guarantees `bind_data` is non-null, properly aligned, and lives for the query.
    let bind = unsafe { &*bind_ptr };

    let nfields = bind.arrow_schema.fields().len();
    // Filter out DuckDB virtual columns such as COLUMN_IDENTIFIER_ROW_ID (u64::MAX).
    let col_indices: Vec<usize> = init
        .get_column_indices()
        .into_iter()
        .filter_map(|i| usize::try_from(i).ok().filter(|&idx| idx < nfields))
        .collect();
    let has_projected_cols = !col_indices.is_empty();
    let projected_cols = if col_indices.is_empty() {
        if nfields > 0 { vec![0] } else { Vec::new() }
    } else {
        col_indices
    };

    let mut sorted_cols = projected_cols.clone();
    sorted_cols.sort_unstable();
    sorted_cols.dedup();
    let col_remap: Vec<usize> = if !has_projected_cols {
        Vec::new()
    } else {
        projected_cols
            .iter()
            .map(|c| sorted_cols.binary_search(c).unwrap_or(0))
            .collect()
    };
    let proj_fields: Vec<_> = sorted_cols
        .iter()
        .map(|&i| bind.arrow_schema.field(i).clone())
        .collect();
    let proj_schema = Arc::new(arrow_schema::Schema::new(proj_fields));

    let max_threads = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4);

    let file = Arc::new(File::open(&bind.path)?);
    let file_len = file.metadata()?.len();
    let budget = Some(SegmentBudget::new(256 * 1024 * 1024));
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), budget));
    let obj_id = scheduler.register(ObjectSpec::new(
        ObjectIdentity::named(bind.path.as_str()),
        max_threads.max(16),
        Some(CoalesceConfig::nvme()),
        Some(file_len),
    ));
    let driver = LocalFileDriver::new();
    driver.insert(obj_id, Arc::clone(&file), file_len);
    let io_driver: Arc<dyn HostIoDriver> = Arc::new(driver);
    let session = default_vortex_session();

    let projection: Vec<FieldId> = sorted_cols.iter().copied().map(FieldId).collect();
    let proj_mask = ColMask::from_indices(projection);

    let plan: Arc<Plan> = if bind.is_vortex {
        use vortex_io::session::RuntimeSessionExt;
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let _guard = rt.enter();
        let sess_with_rt = session.clone().with_tokio();
        let vf = rt.block_on(sess_with_rt.open_options().open_path(&bind.path))?;
        VortexPlanBuilder::new(session.clone(), obj_id).build(
            vf.footer().layout(),
            vf.segment_source(),
            Arc::clone(vf.footer().segment_map()),
        )?
    } else {
        let meta = Arc::new(
            parquet::file::metadata::ParquetMetaDataReader::new()
                .parse_and_finish(file.as_ref())?,
        );
        ParquetPlanBuilder::new(session.clone(), obj_id).build(meta)?
    };

    let bound_filter = bind_filter_clauses(&bind.filter_clauses, plan.dtype())?;
    let blueprint = Arc::new(Blueprint::compile(plan.dtype(), bound_filter, proj_mask)?);

    let scan = Arc::new(
        Scan::open_with_scheduler(plan, blueprint, scheduler, OrderMode::Unordered)
            .with_session(session),
    );

    init.set_max_threads(max_threads as u64);

    Ok(ScandalInitData {
        scan,
        io_driver,
        proj_schema,
        col_remap,
        pending_batches: Mutex::new(Vec::new()),
        scanners: Mutex::new(Vec::new()),
    })
}

fn poll_chunk(init: &ScandalInitData, output: &mut DataChunkHandle) -> Result<(), Box<dyn Error>> {
    loop {
        if let Some((batch, offset)) = {
            let mut pending = init.pending_batches.lock();
            if let Some((batch, offset)) = pending.pop() {
                let remaining = batch.num_rows() - offset;
                let take = remaining.min(2048);
                if offset + take < batch.num_rows() {
                    pending.push((batch.clone(), offset + take));
                }
                Some((batch, offset))
            } else {
                None
            }
        } {
            let take = (batch.num_rows() - offset).min(2048);
            if take == 0 {
                continue;
            }
            fill_data_chunk(&batch, &init.col_remap, offset, take, output)?;
            return Ok(());
        }

        let mut scanner = {
            let mut pool = init.scanners.lock();
            pool.pop().unwrap_or_else(|| {
                SyncPullScanner::new(Arc::clone(&init.scan), 1, Arc::clone(&init.io_driver))
                    .with_schema(Arc::clone(&init.proj_schema))
            })
        };

        match scanner.next_batch()? {
            Some(batch) => {
                init.scanners.lock().push(scanner);
                if batch.num_rows() > 0 {
                    init.pending_batches.lock().push((batch, 0));
                }
            }
            None => {
                init.scanners.lock().push(scanner);
                if init.pending_batches.lock().is_empty() {
                    output.set_len(0);
                    return Ok(());
                }
            }
        }
    }
}

fn fill_data_chunk(
    batch: &RecordBatch,
    col_remap: &[usize],
    offset: usize,
    len: usize,
    output: &mut DataChunkHandle,
) -> Result<(), Box<dyn Error>> {
    for (col_idx, &batch_col_idx) in col_remap.iter().enumerate() {
        let col = batch.column(batch_col_idx);
        match col.data_type() {
            DataType::Int8 => copy_prim::<Int8Type>(col, offset, len, output, col_idx)?,
            DataType::Int16 => copy_prim::<Int16Type>(col, offset, len, output, col_idx)?,
            DataType::Int32 => copy_prim::<Int32Type>(col, offset, len, output, col_idx)?,
            DataType::Int64 => copy_prim::<Int64Type>(col, offset, len, output, col_idx)?,
            DataType::UInt8 => copy_prim::<UInt8Type>(col, offset, len, output, col_idx)?,
            DataType::UInt16 => copy_prim::<UInt16Type>(col, offset, len, output, col_idx)?,
            DataType::UInt32 => copy_prim::<UInt32Type>(col, offset, len, output, col_idx)?,
            DataType::UInt64 => copy_prim::<UInt64Type>(col, offset, len, output, col_idx)?,
            DataType::Float32 => copy_prim::<Float32Type>(col, offset, len, output, col_idx)?,
            DataType::Float64 => copy_prim::<Float64Type>(col, offset, len, output, col_idx)?,
            DataType::Date32 => {
                let arr = col
                    .as_any()
                    .downcast_ref::<Date32Array>()
                    .ok_or("expected Date32Array")?;
                let mut vec = output.flat_vector(col_idx);
                // SAFETY: Date32 is i32 days since epoch, matching DuckDB DATE.
                let dst = unsafe { vec.as_mut_slice::<i32>() };
                dst[..len].copy_from_slice(&arr.values()[offset..offset + len]);
                if arr.null_count() > 0 {
                    for i in 0..len {
                        if arr.is_null(offset + i) {
                            vec.set_null(i);
                        }
                    }
                }
            }
            DataType::Boolean => {
                let arr = col
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .ok_or("expected BooleanArray")?;
                let mut vec = output.flat_vector(col_idx);
                let has_nulls = arr.null_count() > 0;
                // SAFETY: DuckDB BOOLEAN is 1-byte (0 or 1); writing via u8 avoids &mut [bool] UB.
                {
                    let dst = unsafe { vec.as_mut_slice::<u8>() };
                    for i in 0..len {
                        if !has_nulls || !arr.is_null(offset + i) {
                            dst[i] = u8::from(arr.value(offset + i));
                        }
                    }
                }
                if has_nulls {
                    for i in 0..len {
                        if arr.is_null(offset + i) {
                            vec.set_null(i);
                        }
                    }
                }
            }
            DataType::Utf8 => {
                let arr = col
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or("expected StringArray")?;
                let mut vec = output.flat_vector(col_idx);
                for i in 0..len {
                    if arr.is_null(offset + i) {
                        vec.set_null(i);
                    } else {
                        vec.insert(i, arr.value(offset + i));
                    }
                }
            }
            DataType::LargeUtf8 => {
                let arr = col
                    .as_any()
                    .downcast_ref::<LargeStringArray>()
                    .ok_or("expected LargeStringArray")?;
                let mut vec = output.flat_vector(col_idx);
                for i in 0..len {
                    if arr.is_null(offset + i) {
                        vec.set_null(i);
                    } else {
                        vec.insert(i, arr.value(offset + i));
                    }
                }
            }
            DataType::Utf8View => {
                let arr = col
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .ok_or("expected StringViewArray")?;
                let mut vec = output.flat_vector(col_idx);
                for i in 0..len {
                    if arr.is_null(offset + i) {
                        vec.set_null(i);
                    } else {
                        vec.insert(i, arr.value(offset + i));
                    }
                }
            }
            other => {
                return Err(
                    format!("unsupported Arrow DataType in scandal-duckdb: {other:?}").into(),
                );
            }
        }
    }
    output.set_len(len);
    Ok(())
}

fn copy_prim<P: ArrowPrimitiveType>(
    col: &Arc<dyn Array>,
    offset: usize,
    len: usize,
    output: &mut DataChunkHandle,
    col_idx: usize,
) -> Result<(), Box<dyn Error>> {
    let arr = col
        .as_any()
        .downcast_ref::<PrimitiveArray<P>>()
        .ok_or("unexpected PrimitiveArray type")?;
    let mut vec = output.flat_vector(col_idx);
    // SAFETY: Caller matched DataType to P::Native, which has identical layout in DuckDB FlatVector.
    let dst = unsafe { vec.as_mut_slice::<P::Native>() };
    dst[..len].copy_from_slice(&arr.values()[offset..offset + len]);
    if arr.null_count() > 0 {
        for i in 0..len {
            if arr.is_null(offset + i) {
                vec.set_null(i);
            }
        }
    }
    Ok(())
}

fn arrow_type_to_duckdb(dt: &DataType) -> Result<LogicalTypeHandle, Box<dyn Error>> {
    let id = match dt {
        DataType::Boolean => LogicalTypeId::Boolean,
        DataType::Int8 => LogicalTypeId::Tinyint,
        DataType::Int16 => LogicalTypeId::Smallint,
        DataType::Int32 => LogicalTypeId::Integer,
        DataType::Int64 => LogicalTypeId::Bigint,
        DataType::UInt8 => LogicalTypeId::UTinyint,
        DataType::UInt16 => LogicalTypeId::USmallint,
        DataType::UInt32 => LogicalTypeId::UInteger,
        DataType::UInt64 => LogicalTypeId::UBigint,
        DataType::Float32 => LogicalTypeId::Float,
        DataType::Float64 => LogicalTypeId::Double,
        DataType::Date32 => LogicalTypeId::Date,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => LogicalTypeId::Varchar,
        other => {
            return Err(format!("unsupported Arrow DataType for DuckDB schema: {other:?}").into());
        }
    };
    Ok(LogicalTypeHandle::from(id))
}

fn parse_filter_clauses(
    s: &str,
    schema: &SchemaRef,
) -> Result<Vec<ParsedFilterClause>, Box<dyn Error>> {
    use vortex_array::scalar::Scalar;
    let mut parts = Vec::new();
    for raw in s.split(" AND ") {
        let clause = raw.trim();
        if clause.is_empty() {
            continue;
        }
        let (op_str, op) = if clause.contains(">=") {
            (">=", CompareOperator::Gte)
        } else if clause.contains("<=") {
            ("<=", CompareOperator::Lte)
        } else if clause.contains("!=") {
            ("!=", CompareOperator::NotEq)
        } else if clause.contains('>') {
            (">", CompareOperator::Gt)
        } else if clause.contains('<') {
            ("<", CompareOperator::Lt)
        } else if clause.contains('=') {
            ("=", CompareOperator::Eq)
        } else {
            return Err(format!("unsupported filter clause: {clause}").into());
        };
        let (col_name, val_str) = clause
            .split_once(op_str)
            .ok_or_else(|| format!("invalid filter clause: {clause}"))?;
        let col_name = col_name.trim();
        let val_str = val_str.trim().trim_matches('\'');
        let field = schema
            .fields()
            .iter()
            .find(|f| f.name() == col_name)
            .ok_or_else(|| format!("unknown filter column: {col_name}"))?;
        let (raw_lit, float_order) = match field.data_type() {
            DataType::Int32 | DataType::Date32 => (
                Scalar::from(val_str.parse::<i32>()?),
                FloatOrder::TotalOrder,
            ),
            DataType::Int64 => (
                Scalar::from(val_str.parse::<i64>()?),
                FloatOrder::TotalOrder,
            ),
            DataType::Float64 => (Scalar::from(val_str.parse::<f64>()?), FloatOrder::Ieee754),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                (Scalar::from(val_str), FloatOrder::TotalOrder)
            }
            other => {
                return Err(format!("unsupported filter column type {other:?}").into());
            }
        };
        parts.push(ParsedFilterClause {
            col_name: col_name.to_owned(),
            op,
            raw_lit,
            float_order,
        });
    }
    Ok(parts)
}

fn bind_filter_clauses(
    clauses: &[ParsedFilterClause],
    root_dtype: &vortex_array::dtype::DType,
) -> Result<Option<BoundExpression>, Box<dyn Error>> {
    use vortex_array::dtype::DType;
    use vortex_array::scalar::Scalar;
    if clauses.is_empty() {
        return Ok(None);
    }
    let mut exprs = Vec::with_capacity(clauses.len());
    for c in clauses {
        let col_expr = bound::col(c.col_name.as_str(), root_dtype.clone());
        let col_nonnull = col_expr.dtype().as_nonnullable();
        let aligned_lit = match &col_nonnull {
            DType::Extension(ext_dt) => {
                let storage_target = ext_dt.storage_dtype().as_nonnullable();
                let storage_val = if c.raw_lit.dtype() == &storage_target {
                    c.raw_lit.clone()
                } else {
                    c.raw_lit.cast(&storage_target)?
                };
                Scalar::extension_ref(ext_dt.clone(), storage_val)
            }
            target if c.raw_lit.dtype() == target => c.raw_lit.clone(),
            target => c.raw_lit.cast(target)?,
        };
        exprs.push(bound::compare_with_mode(
            c.op,
            ScalarCompareMode::new(c.float_order),
            col_expr,
            bound::lit(aligned_lit),
        ));
    }
    Ok(bound::and_collect(exprs))
}
