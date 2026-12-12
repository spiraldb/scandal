//! Registering a table's objects for I/O, and the helpers registration and scans share.

use std::future::{Future, poll_fn};
use std::sync::Arc;
use std::task::Poll;

use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::common::stats::Precision;
use datafusion::common::{
    ColumnStatistics, DataFusionError, Result as DFResult, ScalarValue, Statistics,
};
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use rustc_hash::FxHashMap;
use scandal::host::{HostIoDriver, LocalFileDriver};
use scandal::io::{CoalesceConfig, IoScheduler, ObjectId, ObjectSpec};
use scandal::plan::{
    AggRequest, AggregateEmptyOptions, AggregateFnRef, AggregateFnVTableExt, FieldId,
    NumericalAggregateOpts,
};
use scandal::source::ScanSource;
use scandal_tokio::ScanRuntime;
use scandal_tokio::{ObjectStoreDriver, SharedIoPump};
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::scalar::{PValue, Scalar};
use vortex_error::{VortexError, VortexResult};

use super::*;

pub(crate) fn register_storage_objects(
    storage: &ScandalStorage,
    scheduler: &IoScheduler,
    coalesce: Option<CoalesceConfig>,
) -> VortexResult<(Arc<dyn HostIoDriver>, Vec<RegisteredObjectSpec>)> {
    match storage {
        ScandalStorage::LocalFiles { files } => {
            let driver = LocalFileDriver::new();
            let mut specs = Vec::with_capacity(files.len());
            for entry in files.iter() {
                let identity = local_file_object_identity(&entry.path);
                let obj_id = scheduler.register(ObjectSpec::new(
                    identity.clone(),
                    128,
                    coalesce,
                    Some(entry.len),
                ));
                driver.insert(obj_id, Arc::clone(&entry.file), entry.len);
                specs.push((obj_id, Some(entry.len), identity));
            }
            let io_driver: Arc<dyn HostIoDriver> = Arc::new(driver);
            Ok((io_driver, specs))
        }
        ScandalStorage::ObjectStore {
            store,
            objects,
            sidecars,
        } => {
            let rt_handle = tokio::runtime::Handle::try_current().ok();
            let driver = ObjectStoreDriver::new(Arc::clone(store), rt_handle);
            let mut register = |entry: &ScandalObjectEntry| {
                let identity = entry.object_identity();
                let obj_id = scheduler.register(ObjectSpec::new(
                    identity.clone(),
                    128,
                    coalesce,
                    entry.size,
                ));
                driver.register_path(obj_id, entry.path.clone());
                (obj_id, entry.size, identity)
            };
            let specs = objects.iter().map(&mut register).collect();
            sidecars.iter().for_each(|entry| {
                register(entry);
            });
            let io_driver: Arc<dyn HostIoDriver> = Arc::new(driver);
            Ok((io_driver, specs))
        }
    }
}

pub(crate) fn register_storage_objects_with_runtime(
    storage: &ScandalStorage,
    runtime: &Arc<ScanRuntime>,
    coalesce: Option<CoalesceConfig>,
) -> VortexResult<Vec<RegisteredObjectSpec>> {
    match storage {
        ScandalStorage::LocalFiles { files } => {
            let mut specs = Vec::with_capacity(files.len());
            for entry in files.iter() {
                let identity = local_file_object_identity(&entry.path);
                let (obj_id, _) = runtime
                    .register_local_file(&entry.path, 128, coalesce)
                    .map_err(VortexError::from)?;
                specs.push((obj_id, Some(entry.len), identity));
            }
            Ok(specs)
        }
        ScandalStorage::ObjectStore {
            store,
            objects,
            sidecars,
        } => {
            let specs = objects
                .iter()
                .map(|entry| {
                    let identity = entry.object_identity();
                    let obj_id = if identity.version.is_some() {
                        runtime.register_object_store_with_spec(
                            ObjectSpec::new(identity.clone(), 128, coalesce, entry.size),
                            Arc::clone(store),
                            entry.path.clone(),
                        )
                    } else {
                        runtime.register_object_store_path(
                            Arc::clone(store),
                            entry.path.clone(),
                            entry.size,
                            128,
                            coalesce,
                        )
                    };
                    (obj_id, entry.size, identity)
                })
                .collect();
            // A sidecar keeps the identity its file's plans register it under, so both resolve
            // to one object.
            for entry in sidecars.iter() {
                runtime.register_object_store_with_spec(
                    ObjectSpec::new(entry.object_identity(), 128, coalesce, entry.size),
                    Arc::clone(store),
                    entry.path.clone(),
                );
            }
            Ok(specs)
        }
    }
}

pub(super) async fn resolve_entry_size(
    store: &Arc<dyn ObjectStore>,
    entry: ScandalObjectEntry,
) -> DFResult<ScandalObjectEntry> {
    if entry.size.is_some() && entry.version.is_some() {
        return Ok(entry);
    }
    let meta = store
        .head(&entry.path)
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let mut resolved = ScandalObjectEntry::from_object_meta(&meta);
    resolved.path = entry.path;
    if let Some(sz) = entry.size {
        resolved.size = Some(sz);
    }
    if let Some(ver) = entry.version {
        resolved.version = Some(ver);
    }
    Ok(resolved)
}

/// Drives a sans-IO `IoCx` open future via `pump`, running `pread` inline with zero async yield
/// when `pump` uses a synchronous driver such as `LocalFileDriver`.
pub(crate) async fn drive_with_pump<F, T>(fut: F, pump: &Arc<SharedIoPump>) -> T
where
    F: Future<Output = T>,
{
    let mut pinned = std::pin::pin!(fut);
    poll_fn(|cx| {
        loop {
            if let Poll::Ready(out) = pinned.as_mut().poll(cx) {
                return Poll::Ready(out);
            }
            let prev_gets = pump.metrics().physical_gets;
            pump.kick();
            if pump.io_driver().is_synchronous() && pump.metrics().physical_gets > prev_gets {
                continue;
            }
            return Poll::Pending;
        }
    })
    .await
}

/// The spec `object` was registered on `scheduler` with, to open its file by.
pub(crate) fn registered_spec(scheduler: &IoScheduler, object: ObjectId) -> DFResult<ObjectSpec> {
    scheduler
        .object_spec(object)
        .ok_or_else(|| DataFusionError::Internal(format!("object {object:?} is not registered")))
}

/// Maps `VortexError` to `DataFusionError::External`.
pub(crate) fn vortex_to_df_err(err: VortexError) -> DataFusionError {
    DataFusionError::External(Box::new(err))
}

pub(super) fn normalize_exposed_schema(schema: &SchemaRef) -> SchemaRef {
    let mut changed = false;
    let fields: Vec<Arc<Field>> = schema
        .fields()
        .iter()
        .map(|f| match f.data_type() {
            DataType::Utf8 | DataType::LargeUtf8 => {
                changed = true;
                Arc::new(f.as_ref().clone().with_data_type(DataType::Utf8View))
            }
            DataType::Binary | DataType::LargeBinary => {
                changed = true;
                Arc::new(f.as_ref().clone().with_data_type(DataType::BinaryView))
            }
            _ => Arc::clone(f),
        })
        .collect();
    if changed {
        Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
    } else {
        Arc::clone(schema)
    }
}

/// Builds DataFusion [`Statistics`] with uncompressed Arrow primitive byte widths and exact
/// file-level integer/date `[min, max]` + `null_count = 0` bounds (matching DataFusion's
/// `ListingTable` / `DataSourceExec` cardinality & `JoinSelection` contract).
pub(crate) fn build_schema_statistics(
    schema: &Schema,
    projection: Option<&[usize]>,
    total_rows: u64,
    file_int_bounds: &FxHashMap<FieldId, (i64, i64)>,
    has_deletes: bool,
    is_inexact: bool,
) -> Statistics {
    let rows_usize = usize::try_from(total_rows).unwrap_or(usize::MAX);
    let fixed_row_width: Option<usize> = schema.fields().iter().try_fold(0usize, |acc, f| {
        f.data_type().primitive_width().map(|w| acc + w)
    });
    let total_byte_size = match fixed_row_width {
        Some(w) => Precision::Exact(rows_usize.saturating_mul(w)),
        None => Precision::Absent,
    };

    let mut col_stats = Vec::with_capacity(schema.fields().len());
    for (slot, field) in schema.fields().iter().enumerate() {
        let tbl_idx = projection
            .and_then(|p| p.get(slot).copied())
            .unwrap_or(slot);
        if !has_deletes
            && let Some(&(lo, hi)) = file_int_bounds.get(&FieldId(tbl_idx))
            && let (Some(lo_sv), Some(hi_sv)) = (
                i64_to_df_scalar(lo, field.data_type()),
                i64_to_df_scalar(hi, field.data_type()),
            )
        {
            col_stats.push(ColumnStatistics {
                null_count: Precision::Exact(0),
                max_value: Precision::Exact(hi_sv),
                min_value: Precision::Exact(lo_sv),
                sum_value: Precision::Absent,
                distinct_count: Precision::Absent,
                byte_size: Precision::Absent,
            });
        } else {
            col_stats.push(ColumnStatistics::new_unknown());
        }
    }

    let mut stats = Statistics {
        num_rows: Precision::Exact(rows_usize),
        total_byte_size,
        column_statistics: col_stats,
    };
    if is_inexact {
        stats = stats.to_inexact();
    }
    stats
}

pub(super) fn i64_to_df_scalar(val: i64, dt: &DataType) -> Option<ScalarValue> {
    match dt {
        DataType::Int8 => i8::try_from(val).ok().map(|v| ScalarValue::Int8(Some(v))),
        DataType::Int16 => i16::try_from(val).ok().map(|v| ScalarValue::Int16(Some(v))),
        DataType::Int32 => i32::try_from(val).ok().map(|v| ScalarValue::Int32(Some(v))),
        DataType::Date32 => i32::try_from(val)
            .ok()
            .map(|v| ScalarValue::Date32(Some(v))),
        DataType::Int64 => Some(ScalarValue::Int64(Some(val))),
        DataType::Date64 => Some(ScalarValue::Date64(Some(val))),
        DataType::UInt8 => u8::try_from(val).ok().map(|v| ScalarValue::UInt8(Some(v))),
        DataType::UInt16 => u16::try_from(val)
            .ok()
            .map(|v| ScalarValue::UInt16(Some(v))),
        DataType::UInt32 => u32::try_from(val)
            .ok()
            .map(|v| ScalarValue::UInt32(Some(v))),
        _ => None,
    }
}

/// Extracts exact non-null integer `[min, max]` bounds per column across every file's metadata
/// (used internally to elide 100%-tautological runtime `DynamicFilter` bounds without altering
/// DataFusion's join selection statistics).
pub(super) fn extract_file_int_bounds(
    schema: &Schema,
    files: &[Arc<dyn ScanSource>],
) -> Arc<FxHashMap<FieldId, (i64, i64)>> {
    let mut out = FxHashMap::default();
    if files.is_empty() {
        return Arc::new(out);
    }
    for (col_idx, field) in schema.fields().iter().enumerate() {
        let bounds = files
            .iter()
            .try_fold((i64::MAX, i64::MIN), |(lo, hi), file| {
                let (file_lo, file_hi, nulls) =
                    summarize_int_bounds(file.as_ref(), FieldId(col_idx), field)?;
                (nulls == 0).then_some((lo.min(file_lo), hi.max(file_hi)))
            });
        if let Some(bounds) = bounds {
            out.insert(FieldId(col_idx), bounds);
        }
    }
    Arc::new(out)
}

/// File `file`'s exact `(min, max, null_count)` of integer column `col`, asked through
/// [`ScanSource::summarize`]; `None` unless all three are answered and both bounds convert.
fn summarize_int_bounds(
    file: &dyn ScanSource,
    col: FieldId,
    field: &Field,
) -> Option<(i64, i64, u64)> {
    let ask = |func: AggregateFnRef| {
        let request = AggRequest::top_field(file.dtype(), col, func).ok()?;
        file.summarize(&request)
    };
    let nulls = vx_scalar_u64(&ask(NullCount.bind(AggregateEmptyOptions))?)?;
    let lo = vx_scalar_to_i64(
        &ask(Min.bind(NumericalAggregateOpts::default()))?,
        field.data_type(),
    )?;
    let hi = vx_scalar_to_i64(
        &ask(Max.bind(NumericalAggregateOpts::default()))?,
        field.data_type(),
    )?;
    Some((lo, hi, nulls))
}

pub(crate) fn vx_scalar_u64(s: &Scalar) -> Option<u64> {
    match s.as_primitive_opt()?.pvalue()? {
        PValue::U8(v) => Some(u64::from(v)),
        PValue::U16(v) => Some(u64::from(v)),
        PValue::U32(v) => Some(u64::from(v)),
        PValue::U64(v) => Some(v),
        PValue::I8(v) => u64::try_from(v).ok(),
        PValue::I16(v) => u64::try_from(v).ok(),
        PValue::I32(v) => u64::try_from(v).ok(),
        PValue::I64(v) => u64::try_from(v).ok(),
        _ => None,
    }
}

pub(super) fn vx_scalar_to_i64(s: &Scalar, dt: &DataType) -> Option<i64> {
    let storage = s.as_extension_opt().map(|ext| ext.to_storage_scalar());
    let base = storage.as_ref().unwrap_or(s);
    let pv = base.as_primitive_opt()?.pvalue()?;
    match (pv, dt) {
        (PValue::I8(v), DataType::Int8) => Some(i64::from(v)),
        (PValue::I16(v), DataType::Int16) => Some(i64::from(v)),
        (PValue::I32(v), DataType::Int32 | DataType::Date32) => Some(i64::from(v)),
        (PValue::I64(v), DataType::Int64 | DataType::Date64) => Some(v),
        (PValue::U8(v), DataType::UInt8) => Some(i64::from(v)),
        (PValue::U16(v), DataType::UInt16) => Some(i64::from(v)),
        (PValue::U32(v), DataType::UInt32) => Some(i64::from(v)),
        (PValue::U64(v), DataType::UInt64) => i64::try_from(v).ok(),
        _ => None,
    }
}
