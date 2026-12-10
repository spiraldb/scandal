//! DataFusion 56 [`TableProvider`] implementation (`ScandalTableProvider`) for Vortex and Parquet.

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
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::file::statistics::Statistics as ParquetColStats;
use rustc_hash::FxHashMap;
use scandal::ScanRuntime;
use scandal::host::{HostIoDriver, LocalFileDriver, ObjectStoreDriver, SharedIoPump};
use scandal::io::{
    ByteRead, CoalesceConfig, IoScheduler, IoScope, IoSession, ObjectId, ObjectIdentity,
    ObjectSpec, Priority, ReadBatchBuilder, ReadBatchStep, ReadTarget,
};
use scandal::plan::{FieldId, IoCx};
use scandal_parquet::{ParquetMetadataLoader, ParquetSchemaMap};
use scandal_vortex::VortexPlanBuilder;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::FieldPath;
use vortex_array::scalar::{PValue, Scalar};
use vortex_array::stats::{Precision as VxPrecision, Stat};
use vortex_arrow::ArrowSessionExt;
use vortex_error::{VortexError, VortexResult, vortex_err};
use vortex_file::Footer;
use vortex_layout::layouts::zoned::Zoned;
use vortex_session::VortexSession;

// Per-zone Vortex statistics extracted from a `ZonedLayout` auxiliary stats segment.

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
        ScandalStorage::ObjectStore { store, objects } => {
            let rt_handle = tokio::runtime::Handle::try_current().ok();
            let driver = ObjectStoreDriver::new(Arc::clone(store), rt_handle);
            let mut specs = Vec::with_capacity(objects.len());
            for entry in objects.iter() {
                let identity = entry.object_identity();
                let obj_id = scheduler.register(ObjectSpec::new(
                    identity.clone(),
                    128,
                    coalesce,
                    entry.size,
                ));
                driver.register_path(obj_id, entry.path.clone());
                specs.push((obj_id, entry.size, identity));
            }
            let io_driver: Arc<dyn HostIoDriver> = Arc::new(driver);
            Ok((io_driver, specs))
        }
        ScandalStorage::Mixed { store, .. } => {
            let rt_handle = tokio::runtime::Handle::try_current().ok();
            let driver = ObjectStoreDriver::new(Arc::clone(store), rt_handle);
            let io_driver: Arc<dyn HostIoDriver> = Arc::new(driver);
            Ok((io_driver, Vec::new()))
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
        ScandalStorage::ObjectStore { store, objects } => {
            let mut specs = Vec::with_capacity(objects.len());
            for entry in objects.iter() {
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
                specs.push((obj_id, entry.size, identity));
            }
            Ok(specs)
        }
        ScandalStorage::Mixed { .. } => Ok(Vec::new()),
    }
}

#[derive(Clone, Debug)]
pub(crate) enum RegisteredMixedPartition {
    Vortex {
        object_id: ObjectId,
        size: Option<u64>,
        object_identity: ObjectIdentity,
    },
    Parquet {
        object_id: ObjectId,
        size: Option<u64>,
        object_identity: ObjectIdentity,
    },
    #[cfg(feature = "iceberg")]
    Iceberg {
        entry: crate::iceberg::IcebergPartitionEntry,
        data_object_id: ObjectId,
        data_size: Option<u64>,
        data_identity: ObjectIdentity,
        dv_object_id: Option<ObjectId>,
    },
    #[cfg(feature = "orc")]
    Orc {
        object_id: ObjectId,
        size: Option<u64>,
    },
    #[cfg(feature = "duckdb")]
    DuckDb {
        entry: crate::duckdb::DuckDbPartitionEntry,
        object_id: ObjectId,
        size: Option<u64>,
    },
}

impl RegisteredMixedPartition {
    pub(crate) const fn data_size(&self) -> Option<u64> {
        match self {
            Self::Vortex { size, .. } | Self::Parquet { size, .. } => *size,
            #[cfg(feature = "iceberg")]
            Self::Iceberg { data_size, .. } => *data_size,
            #[cfg(feature = "orc")]
            Self::Orc { size, .. } => *size,
            #[cfg(feature = "duckdb")]
            Self::DuckDb { size, .. } => *size,
        }
    }
}

pub(crate) fn register_mixed_partitions(
    store: &Arc<dyn ObjectStore>,
    partitions: &[ScandalPartition],
    scheduler: &IoScheduler,
    coalesce: Option<CoalesceConfig>,
) -> (Arc<dyn HostIoDriver>, Vec<RegisteredMixedPartition>) {
    let rt_handle = tokio::runtime::Handle::try_current().ok();
    let driver = ObjectStoreDriver::new(Arc::clone(store), rt_handle);
    let mut out = Vec::with_capacity(partitions.len());

    for part in partitions {
        match part {
            ScandalPartition::Vortex(entry) => {
                let identity = entry.object_identity();
                let obj_id = scheduler.register(ObjectSpec::new(
                    identity.clone(),
                    128,
                    coalesce,
                    entry.size,
                ));
                driver.register_path(obj_id, entry.path.clone());
                out.push(RegisteredMixedPartition::Vortex {
                    object_id: obj_id,
                    size: entry.size,
                    object_identity: identity,
                });
            }
            ScandalPartition::Parquet(entry) => {
                let identity = entry.object_identity();
                let obj_id = scheduler.register(ObjectSpec::new(
                    identity.clone(),
                    128,
                    coalesce,
                    entry.size,
                ));
                driver.register_path(obj_id, entry.path.clone());
                out.push(RegisteredMixedPartition::Parquet {
                    object_id: obj_id,
                    size: entry.size,
                    object_identity: identity,
                });
            }
            #[cfg(feature = "iceberg")]
            ScandalPartition::Iceberg(ice) => {
                let data_identity = ice.data_file.object_identity();
                let data_obj_id = scheduler.register(ObjectSpec::new(
                    data_identity.clone(),
                    128,
                    coalesce,
                    ice.data_file.size,
                ));
                driver.register_path(data_obj_id, ice.data_file.path.clone());
                let dv_object_id = ice.puffin_dv.as_ref().map(|dv| {
                    let dv_id = scheduler.register(ObjectSpec::new(
                        ObjectIdentity::named(dv.path.as_ref()),
                        128,
                        coalesce,
                        dv.object_size,
                    ));
                    driver.register_path(dv_id, dv.path.clone());
                    dv_id
                });
                out.push(RegisteredMixedPartition::Iceberg {
                    entry: ice.clone(),
                    data_object_id: data_obj_id,
                    data_size: ice.data_file.size,
                    data_identity,
                    dv_object_id,
                });
            }
            #[cfg(feature = "orc")]
            ScandalPartition::Orc(entry) => {
                let obj_id = scheduler.register(ObjectSpec::new(
                    ObjectIdentity::named(entry.path.as_ref()),
                    128,
                    coalesce,
                    entry.size,
                ));
                driver.register_path(obj_id, entry.path.clone());
                out.push(RegisteredMixedPartition::Orc {
                    object_id: obj_id,
                    size: entry.size,
                });
            }
            #[cfg(feature = "duckdb")]
            ScandalPartition::DuckDb(duck) => {
                let obj_id = scheduler.register(ObjectSpec::new(
                    ObjectIdentity::named(duck.file.path.as_ref()),
                    128,
                    coalesce,
                    duck.file.size,
                ));
                driver.register_path(obj_id, duck.file.path.clone());
                out.push(RegisteredMixedPartition::DuckDb {
                    entry: duck.clone(),
                    object_id: obj_id,
                    size: duck.file.size,
                });
            }
        }
    }

    let io_driver: Arc<dyn HostIoDriver> = Arc::new(driver);
    (io_driver, out)
}

pub(crate) fn register_mixed_partitions_with_runtime(
    store: &Arc<dyn ObjectStore>,
    partitions: &[ScandalPartition],
    runtime: &Arc<ScanRuntime>,
    coalesce: Option<CoalesceConfig>,
) -> Vec<RegisteredMixedPartition> {
    let mut out = Vec::with_capacity(partitions.len());
    for part in partitions {
        match part {
            ScandalPartition::Vortex(entry) => {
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
                out.push(RegisteredMixedPartition::Vortex {
                    object_id: obj_id,
                    size: entry.size,
                    object_identity: identity,
                });
            }
            ScandalPartition::Parquet(entry) => {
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
                out.push(RegisteredMixedPartition::Parquet {
                    object_id: obj_id,
                    size: entry.size,
                    object_identity: identity,
                });
            }
            #[cfg(feature = "iceberg")]
            ScandalPartition::Iceberg(ice) => {
                let data_identity = ice.data_file.object_identity();
                let data_obj_id = if data_identity.version.is_some() {
                    runtime.register_object_store_with_spec(
                        ObjectSpec::new(data_identity.clone(), 128, coalesce, ice.data_file.size),
                        Arc::clone(store),
                        ice.data_file.path.clone(),
                    )
                } else {
                    runtime.register_object_store_path(
                        Arc::clone(store),
                        ice.data_file.path.clone(),
                        ice.data_file.size,
                        128,
                        coalesce,
                    )
                };
                let dv_object_id = ice.puffin_dv.as_ref().map(|dv| {
                    runtime.register_object_store_path(
                        Arc::clone(store),
                        dv.path.clone(),
                        dv.object_size,
                        128,
                        coalesce,
                    )
                });
                out.push(RegisteredMixedPartition::Iceberg {
                    entry: ice.clone(),
                    data_object_id: data_obj_id,
                    data_size: ice.data_file.size,
                    data_identity,
                    dv_object_id,
                });
            }
            #[cfg(feature = "orc")]
            ScandalPartition::Orc(entry) => {
                let obj_id = runtime.register_object_store_path(
                    Arc::clone(store),
                    entry.path.clone(),
                    entry.size,
                    128,
                    coalesce,
                );
                out.push(RegisteredMixedPartition::Orc {
                    object_id: obj_id,
                    size: entry.size,
                });
            }
            #[cfg(feature = "duckdb")]
            ScandalPartition::DuckDb(duck) => {
                let obj_id = runtime.register_object_store_path(
                    Arc::clone(store),
                    duck.file.path.clone(),
                    duck.file.size,
                    128,
                    coalesce,
                );
                out.push(RegisteredMixedPartition::DuckDb {
                    entry: duck.clone(),
                    object_id: obj_id,
                    size: duck.file.size,
                });
            }
        }
    }
    out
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

pub(super) async fn resolve_partition_sizes(
    store: &Arc<dyn ObjectStore>,
    part: ScandalPartition,
) -> DFResult<ScandalPartition> {
    match part {
        ScandalPartition::Vortex(e) => Ok(ScandalPartition::Vortex(
            resolve_entry_size(store, e).await?,
        )),
        ScandalPartition::Parquet(e) => Ok(ScandalPartition::Parquet(
            resolve_entry_size(store, e).await?,
        )),
        #[cfg(feature = "iceberg")]
        ScandalPartition::Iceberg(mut ice) => {
            ice.data_file = resolve_entry_size(store, ice.data_file).await?;
            Ok(ScandalPartition::Iceberg(ice))
        }
        #[cfg(feature = "orc")]
        ScandalPartition::Orc(e) => Ok(ScandalPartition::Orc(resolve_entry_size(store, e).await?)),
        #[cfg(feature = "duckdb")]
        ScandalPartition::DuckDb(mut duck) => {
            duck.file = resolve_entry_size(store, duck.file).await?;
            Ok(ScandalPartition::DuckDb(duck))
        }
    }
}

pub(super) async fn inspect_registered_partition(
    want_schema: bool,
    cache_metadata: bool,
    reg: &RegisteredMixedPartition,
    session: &VortexSession,
    io_cx: &mut IoCx<'_>,
    pump: &Arc<SharedIoPump>,
) -> DFResult<(Option<SchemaRef>, u64, Option<ScandalPartition>, bool)> {
    let _ = cache_metadata;
    match reg {
        RegisteredMixedPartition::Parquet {
            object_id, size, ..
        } => {
            let loader = ParquetMetadataLoader::new(*object_id, size.unwrap_or(0));
            let meta = drive_with_pump(loader.load_footer(io_cx), pump)
                .await
                .map_err(vortex_to_df_err)?;
            let rows = (0..meta.num_row_groups())
                .map(|rg| u64::try_from(meta.row_group(rg).num_rows()).unwrap_or(0))
                .sum();
            let schema_opt = if want_schema {
                let sm = ParquetSchemaMap::try_new(&meta, ArrowReaderOptions::new(), session)
                    .map_err(vortex_to_df_err)?;
                Some(normalize_exposed_schema(sm.arrow_schema()))
            } else {
                None
            };
            Ok((schema_opt, rows, None, false))
        }
        RegisteredMixedPartition::Vortex {
            object_id,
            size,
            object_identity,
        } => {
            let builder = VortexPlanBuilder::new(session.clone(), *object_id)
                .with_object_identity(object_identity.clone());
            let (footer, _) = drive_with_pump(builder.open_sans_io(*size, io_cx), pump)
                .await
                .map_err(vortex_to_df_err)?;
            let rows = footer.layout().row_count();
            let schema_opt = if want_schema {
                let arrow_schema = session
                    .arrow()
                    .to_arrow_schema(footer.layout().dtype())
                    .map_err(vortex_to_df_err)?;
                Some(normalize_exposed_schema(&Arc::new(arrow_schema)))
            } else {
                None
            };
            Ok((schema_opt, rows, None, false))
        }
        #[cfg(feature = "iceberg")]
        RegisteredMixedPartition::Iceberg {
            entry,
            data_object_id,
            data_size,
            data_identity,
            ..
        } => {
            let ice_has_deletes = entry.puffin_dv.is_some();
            if !want_schema {
                return Ok((None, entry.row_count, None, ice_has_deletes));
            }
            match entry.data_format {
                crate::iceberg::IcebergDataFormat::Parquet => {
                    let loader =
                        ParquetMetadataLoader::new(*data_object_id, data_size.unwrap_or(0));
                    let meta = drive_with_pump(loader.load_footer(io_cx), pump)
                        .await
                        .map_err(vortex_to_df_err)?;
                    let sm = ParquetSchemaMap::try_new(&meta, ArrowReaderOptions::new(), session)
                        .map_err(vortex_to_df_err)?;
                    Ok((
                        Some(normalize_exposed_schema(sm.arrow_schema())),
                        entry.row_count,
                        None,
                        ice_has_deletes,
                    ))
                }
                crate::iceberg::IcebergDataFormat::Vortex => {
                    let builder = VortexPlanBuilder::new(session.clone(), *data_object_id)
                        .with_object_identity(data_identity.clone());
                    let (footer, _) =
                        drive_with_pump(builder.open_sans_io(*data_size, io_cx), pump)
                            .await
                            .map_err(vortex_to_df_err)?;
                    let arrow_schema = session
                        .arrow()
                        .to_arrow_schema(footer.layout().dtype())
                        .map_err(vortex_to_df_err)?;
                    Ok((
                        Some(normalize_exposed_schema(&Arc::new(arrow_schema))),
                        entry.row_count,
                        None,
                        ice_has_deletes,
                    ))
                }
            }
        }
        #[cfg(feature = "orc")]
        RegisteredMixedPartition::Orc { object_id, size } => {
            let (raw_schema, rows) = drive_with_pump(
                crate::orc::inspect_orc_stripe(*object_id, *size, io_cx),
                pump,
            )
            .await
            .map_err(vortex_to_df_err)?;
            let schema_opt = want_schema.then(|| normalize_exposed_schema(&raw_schema));
            Ok((schema_opt, rows, None, false))
        }
        #[cfg(feature = "duckdb")]
        RegisteredMixedPartition::DuckDb {
            entry,
            object_id,
            size,
        } => {
            let inspected = drive_with_pump(
                crate::duckdb::DuckDbFormatBridge::inspect_table(
                    *object_id,
                    *size,
                    &entry.table_name,
                    true,
                    session,
                    io_cx,
                ),
                pump,
            )
            .await
            .map_err(vortex_to_df_err)?;
            let schema_opt = want_schema.then(|| normalize_exposed_schema(&inspected.schema));
            let mut updated = entry.clone();
            updated.has_deletes = inspected.has_deletes;
            if cache_metadata {
                updated.cached = Some((inspected.table, inspected.meta_store));
            }
            Ok((
                schema_opt,
                inspected.live_rows,
                Some(ScandalPartition::DuckDb(updated)),
                inspected.has_deletes,
            ))
        }
    }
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

/// Maps `VortexError` to `DataFusionError::External`.
pub(crate) fn vortex_to_df_err(err: VortexError) -> DataFusionError {
    DataFusionError::External(Box::new(err))
}

pub(crate) fn predicate_touches_struct_col(
    pred: &crate::expr::PushedPredicate,
    schema: &Schema,
) -> bool {
    pred.referenced_cols().iter().any(|fid| {
        schema.fields().get(fid.0).is_some_and(|f| {
            matches!(f.data_type(), DataType::Struct(_))
                && !matches!(
                    f.extension_type_name(),
                    Some("arrow.parquet.variant" | "parquet.variant")
                )
        })
    })
}

fn collect_layout_meta_segment_ids(
    layout: &vortex_layout::LayoutRef,
    wanted: &mut Vec<u32>,
    depth: usize,
) -> VortexResult<()> {
    if depth > 16 {
        return Ok(());
    }
    let mut cur = Arc::clone(layout);
    while let Some(fs) = cur.as_opt::<vortex_layout::layouts::file_stats::FileStats>() {
        let raw_id = *fs.stats_segment();
        if !wanted.contains(&raw_id) {
            wanted.push(raw_id);
        }
        cur = fs.child()?;
    }
    if let Some(variant) = cur.as_opt::<vortex_layout::layouts::variant::Variant>() {
        if let Some(shredded) = variant.slot(2)? {
            collect_layout_meta_segment_ids(&shredded, wanted, depth + 1)?;
        }
        return Ok(());
    }
    if let Some(zoned) = cur.as_opt::<Zoned>() {
        for (zm_idx, zm) in zoned.zone_maps().iter().enumerate() {
            if zm.aggregate_fns().is_empty() {
                continue;
            }
            let Some(stats_layout) = cur.slot(zm_idx + 1)? else {
                continue;
            };
            for seg_id in stats_layout.segment_ids() {
                let raw_id = *seg_id;
                if !wanted.contains(&raw_id) {
                    wanted.push(raw_id);
                }
            }
        }
        return Ok(());
    }
    if cur.dtype().is_struct() {
        let num_fields = cur.nslots().saturating_sub(1);
        for idx in 0..num_fields {
            if let Some(field_layout) = cur.slot(idx + 1)? {
                collect_layout_meta_segment_ids(&field_layout, wanted, depth + 1)?;
            }
        }
    }
    Ok(())
}

/// Collects the Vortex segment IDs needed for `FileStats` and (optionally filtered)
/// `Zoned` / `ZonedV2` zone maps, recursing into shredded `Variant` and nested `Struct` fields.
///
/// When `needed_fields` is `None`, every column's zone-map segments are included.
/// When `needed_fields` is `Some(cols)`, only root `FileStats` and the `Zoned` / `ZonedV2`
/// / `FileStats` segments for columns in `cols` are included.
pub fn collect_vortex_zone_segment_ids(
    footer: &Footer,
    needed_fields: Option<&[usize]>,
) -> VortexResult<Vec<u32>> {
    let mut wanted: Vec<u32> = Vec::new();
    let mut root = Arc::clone(footer.layout());
    while let Some(fs) = root.as_opt::<vortex_layout::layouts::file_stats::FileStats>() {
        let raw_id = *fs.stats_segment();
        if !wanted.contains(&raw_id) {
            wanted.push(raw_id);
        }
        root = fs.child()?;
    }

    let num_fields = root.nslots().saturating_sub(1);
    for idx in 0..num_fields {
        if let Some(cols) = needed_fields
            && !cols.contains(&idx)
        {
            continue;
        }
        if let Some(field_layout) = root.slot(idx + 1)? {
            collect_layout_meta_segment_ids(&field_layout, &mut wanted, 0)?;
        }
    }

    Ok(wanted)
}

/// Fetches a specific list of Vortex segment IDs for one file via `scheduler`.
pub async fn fetch_vortex_segments_by_id(
    footer: &Footer,
    seg_ids: &[u32],
    object_id: ObjectId,
    scheduler: &Arc<IoScheduler>,
    session: &mut IoSession,
    scope: &IoScope,
) -> VortexResult<FxHashMap<u32, BufferHandle>> {
    let mut wanted_segs: Vec<(u32, ReadTarget)> = Vec::with_capacity(seg_ids.len());
    for &raw_id in seg_ids {
        let seg_idx = usize::try_from(raw_id).unwrap_or(usize::MAX);
        if let Some(spec) = footer.segment_map().get(seg_idx) {
            wanted_segs.push((
                raw_id,
                ReadTarget {
                    object: object_id,
                    read: ByteRead::Range {
                        offset: spec.offset,
                        len: spec.length,
                        alignment: spec.alignment,
                    },
                },
            ));
        }
    }
    if wanted_segs.is_empty() {
        return Ok(FxHashMap::default());
    }
    let mut builder = ReadBatchBuilder::with_capacity(wanted_segs.len());
    for &(_, target) in &wanted_segs {
        let _ = builder.add_fetch(target);
    }
    let batch = session.submit_batch(builder, Priority::Pioneer);
    scheduler.flush(session, Some(scope));

    let handles = poll_fn(|cx| match batch.poll() {
        ReadBatchStep::Ready(res) => Poll::Ready(res),
        ReadBatchStep::Blocked(waiter) => {
            if waiter.register(cx.waker().clone()) {
                cx.waker().wake_by_ref();
            }
            Poll::Pending
        }
    })
    .await
    .map_err(|e| vortex_err!("{e}"))?;

    let mut out = FxHashMap::default();
    for ((seg_id, _), handle) in wanted_segs.into_iter().zip(handles) {
        out.insert(seg_id, handle);
    }
    Ok(out)
}

/// Pre-fetches only the requested `seg_ids_per_file` (typically missing `FileStats` and
/// predicate/order-column zone maps) in parallel across `storage`.
pub async fn prefetch_vortex_segments_batch(
    storage: &ScandalStorage,
    footers: &[Footer],
    seg_ids_per_file: &[Vec<u32>],
    config: &ScandalTableConfig,
) -> DFResult<Vec<FxHashMap<u32, BufferHandle>>> {
    if footers.len() != storage.num_files() || seg_ids_per_file.len() != storage.num_files() {
        return Err(DataFusionError::Plan(
            "prefetch_vortex_segments_batch length mismatch".to_owned(),
        ));
    }
    if seg_ids_per_file.iter().all(|v| v.is_empty()) {
        return Ok(vec![FxHashMap::default(); footers.len()]);
    }
    let coalesce = config.effective_coalesce(storage);
    let scheduler = Arc::new(IoScheduler::new(
        config.io_limits.unwrap_or_default(),
        config.build_budget(),
    ));
    let (io_driver, specs) =
        register_storage_objects(storage, &scheduler, coalesce).map_err(vortex_to_df_err)?;
    let pump = SharedIoPump::new(Arc::clone(&scheduler), io_driver);

    let handles: Vec<_> = footers
        .iter()
        .zip(seg_ids_per_file.iter())
        .zip(specs)
        .map(|((footer, seg_ids), (obj_id, _, _))| {
            let sched = Arc::clone(&scheduler);
            let pmp = Arc::clone(&pump);
            let footer = footer.clone();
            let seg_ids = seg_ids.clone();
            tokio::spawn(async move {
                if seg_ids.is_empty() {
                    return Ok::<FxHashMap<u32, BufferHandle>, DataFusionError>(
                        FxHashMap::default(),
                    );
                }
                let io_scope = sched.scope();
                let mut io_session = sched.session(&io_scope);
                let segs = drive_with_pump(
                    fetch_vortex_segments_by_id(
                        &footer,
                        &seg_ids,
                        obj_id,
                        &sched,
                        &mut io_session,
                        &io_scope,
                    ),
                    &pmp,
                )
                .await
                .map_err(vortex_to_df_err)?;
                Ok(segs)
            })
        })
        .collect();
    let mut out = Vec::with_capacity(handles.len());
    for h in handles {
        let segs = h.await.map_err(|e| {
            DataFusionError::Execution(format!("segment prefetch task failed: {e}"))
        })??;
        out.push(segs);
    }
    Ok(out)
}

pub(super) async fn prefetch_vortex_zone_segments(
    footer: &Footer,
    object_id: ObjectId,
    scheduler: &Arc<IoScheduler>,
    session: &mut IoSession,
    scope: &IoScope,
) -> VortexResult<FxHashMap<u32, BufferHandle>> {
    let mut wanted_segs: Vec<(u32, ReadTarget)> = Vec::new();
    let push_seg = |raw_id: u32, wanted_segs: &mut Vec<(u32, ReadTarget)>| {
        if wanted_segs.iter().any(|&(existing, _)| existing == raw_id) {
            return;
        }
        let seg_idx = usize::try_from(raw_id).unwrap_or(usize::MAX);
        if let Some(spec) = footer.segment_map().get(seg_idx) {
            wanted_segs.push((
                raw_id,
                ReadTarget {
                    object: object_id,
                    read: ByteRead::Range {
                        offset: spec.offset,
                        len: spec.length,
                        alignment: spec.alignment,
                    },
                },
            ));
        }
    };

    fn collect_meta_segs(
        layout: &vortex_layout::LayoutRef,
        push_seg: &dyn Fn(u32, &mut Vec<(u32, ReadTarget)>),
        wanted_segs: &mut Vec<(u32, ReadTarget)>,
        depth: usize,
    ) -> VortexResult<()> {
        if depth > 16 {
            return Ok(());
        }
        let mut cur = Arc::clone(layout);
        while let Some(fs) = cur.as_opt::<vortex_layout::layouts::file_stats::FileStats>() {
            push_seg(*fs.stats_segment(), wanted_segs);
            cur = fs.child()?;
        }
        if let Some(variant) = cur.as_opt::<vortex_layout::layouts::variant::Variant>() {
            if let Some(shredded) = variant.slot(2)? {
                collect_meta_segs(&shredded, push_seg, wanted_segs, depth + 1)?;
            }
            return Ok(());
        }
        if let Some(zoned) = cur.as_opt::<Zoned>() {
            for (zm_idx, zm) in zoned.zone_maps().iter().enumerate() {
                if zm.aggregate_fns().is_empty() {
                    continue;
                }
                let Some(stats_layout) = cur.slot(zm_idx + 1)? else {
                    continue;
                };
                for seg_id in stats_layout.segment_ids() {
                    push_seg(*seg_id, wanted_segs);
                }
            }
            return Ok(());
        }
        if cur.dtype().is_struct() {
            let num_fields = cur.nslots().saturating_sub(1);
            for idx in 0..num_fields {
                if let Some(field_layout) = cur.slot(idx + 1)? {
                    collect_meta_segs(&field_layout, push_seg, wanted_segs, depth + 1)?;
                }
            }
        }
        Ok(())
    }

    collect_meta_segs(footer.layout(), &push_seg, &mut wanted_segs, 0)?;

    if wanted_segs.is_empty() {
        return Ok(FxHashMap::default());
    }

    let mut builder = ReadBatchBuilder::with_capacity(wanted_segs.len());
    for &(_, target) in &wanted_segs {
        let _ = builder.add_fetch(target);
    }
    let batch = session.submit_batch(builder, Priority::Pioneer);
    scheduler.flush(session, Some(scope));

    let handles = poll_fn(|cx| match batch.poll() {
        ReadBatchStep::Ready(res) => Poll::Ready(res),
        ReadBatchStep::Blocked(waiter) => {
            if waiter.register(cx.waker().clone()) {
                cx.waker().wake_by_ref();
            }
            Poll::Pending
        }
    })
    .await
    .map_err(|e| vortex_err!("{e}"))?;

    let mut out = FxHashMap::default();
    for ((seg_id, _), handle) in wanted_segs.into_iter().zip(handles) {
        out.insert(seg_id, handle);
    }
    Ok(out)
}

/// Pre-fetches `FileStats` and `Zoned` / `ZonedV2` zone-map segments for pre-parsed Vortex
/// [`Footer`]s corresponding 1-to-1 with the files in `storage`, returning ready-to-use
/// [`CachedFileMetadata::Vortex`] entries for [`crate::ScandalExec::with_cached_metadata`].
pub async fn prefetch_vortex_cached_metadata(
    storage: &ScandalStorage,
    footers: Vec<Footer>,
    config: &ScandalTableConfig,
) -> DFResult<Vec<CachedFileMetadata>> {
    if footers.len() != storage.num_files() {
        return Err(DataFusionError::Plan(format!(
            "prefetch_vortex_cached_metadata expected {} footers for storage, got {}",
            storage.num_files(),
            footers.len()
        )));
    }
    let coalesce = config.effective_coalesce(storage);
    let scheduler = Arc::new(IoScheduler::new(
        config.io_limits.unwrap_or_default(),
        config.build_budget(),
    ));
    let (io_driver, specs) =
        register_storage_objects(storage, &scheduler, coalesce).map_err(vortex_to_df_err)?;
    let pump = SharedIoPump::new(Arc::clone(&scheduler), io_driver);

    let futs = footers
        .into_iter()
        .zip(specs)
        .map(|(footer, (obj_id, _, _))| {
            let sched = Arc::clone(&scheduler);
            let pmp = Arc::clone(&pump);
            async move {
                let io_scope = sched.scope();
                let mut io_session = sched.session(&io_scope);
                let zone_segs = drive_with_pump(
                    prefetch_vortex_zone_segments(
                        &footer,
                        obj_id,
                        &sched,
                        &mut io_session,
                        &io_scope,
                    ),
                    &pmp,
                )
                .await
                .map_err(vortex_to_df_err)?;
                Ok::<CachedFileMetadata, DataFusionError>(CachedFileMetadata::Vortex {
                    footer,
                    zone_segments: Arc::new(zone_segs),
                    decoded_zone_bounds: Arc::new(RwLock::new(FxHashMap::default())),
                    decoded_zone_stats: Arc::new(scandal_vortex::DecodedZoneStatsCache::new()),
                })
            }
        });
    try_join_all(futs).await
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

/// Extracts exact non-null integer `[min, max]` bounds per column across all cached file footers
/// (used internally to elide 100%-tautological runtime `DynamicFilter` bounds without altering
/// DataFusion's join selection statistics).
pub(super) fn extract_file_int_bounds(
    schema: &Schema,
    cached_files: &[CachedFileMetadata],
) -> Arc<FxHashMap<FieldId, (i64, i64)>> {
    let mut out = FxHashMap::default();
    if cached_files.is_empty() || schema.fields().is_empty() {
        return Arc::new(out);
    }

    for (col_idx, field) in schema.fields().iter().enumerate() {
        let mut min_val: Option<i64> = None;
        let mut max_val: Option<i64> = None;
        let mut null_sum: u64 = 0;
        let mut all_valid = true;

        for cached in cached_files {
            match cached {
                CachedFileMetadata::Parquet {
                    metadata,
                    schema_map,
                } => {
                    let Some(leaf_r) = schema_map.leaf_range(FieldId(col_idx)) else {
                        all_valid = false;
                        break;
                    };
                    if leaf_r.len() != 1 || metadata.num_row_groups() == 0 {
                        all_valid = false;
                        break;
                    }
                    let leaf_idx = leaf_r.start;
                    for rg_idx in 0..metadata.num_row_groups() {
                        let col_meta = metadata.row_group(rg_idx).column(leaf_idx);
                        let Some(st) = col_meta.statistics() else {
                            all_valid = false;
                            break;
                        };
                        if st.is_min_max_deprecated() {
                            all_valid = false;
                            break;
                        }
                        if let Some(nc) = st.null_count_opt() {
                            null_sum = null_sum.saturating_add(nc);
                        } else if field.is_nullable() {
                            all_valid = false;
                            break;
                        }
                        let Some((lo, hi)) = parquet_stat_to_i64(st, field.data_type()) else {
                            all_valid = false;
                            break;
                        };
                        min_val = Some(min_val.map_or(lo, |cur| cur.min(lo)));
                        max_val = Some(max_val.map_or(hi, |cur| cur.max(hi)));
                    }
                }
                CachedFileMetadata::Vortex { footer, .. } => {
                    let Some(fs) = footer.statistics() else {
                        all_valid = false;
                        break;
                    };
                    let agg_opt = if let Some(sf) = footer.layout().dtype().as_struct_fields_opt() {
                        sf.field_name(col_idx)
                            .and_then(|n| fs.get_by_path(&FieldPath::from_name(n.clone())))
                    } else if col_idx == 0 {
                        fs.get_by_path(&FieldPath::root())
                    } else {
                        None
                    };
                    let Some((agg_st, _)) = agg_opt else {
                        all_valid = false;
                        break;
                    };
                    if field.is_nullable() {
                        if let Some(nc_fn) = Stat::NullCount.aggregate_fn()
                            && let VxPrecision::Exact(s) = agg_st.get(&nc_fn)
                            && let Some(nc) = vx_scalar_u64(&s)
                        {
                            null_sum = null_sum.saturating_add(nc);
                        } else {
                            all_valid = false;
                            break;
                        }
                    }
                    let lo_opt = Stat::Min.aggregate_fn().and_then(|f| match agg_st.get(&f) {
                        VxPrecision::Exact(s) | VxPrecision::Inexact(s) => {
                            vx_scalar_to_i64(&s, field.data_type())
                        }
                        VxPrecision::Absent => None,
                    });
                    let hi_opt = Stat::Max.aggregate_fn().and_then(|f| match agg_st.get(&f) {
                        VxPrecision::Exact(s) | VxPrecision::Inexact(s) => {
                            vx_scalar_to_i64(&s, field.data_type())
                        }
                        VxPrecision::Absent => None,
                    });
                    let (Some(lo), Some(hi)) = (lo_opt, hi_opt) else {
                        all_valid = false;
                        break;
                    };
                    min_val = Some(min_val.map_or(lo, |cur| cur.min(lo)));
                    max_val = Some(max_val.map_or(hi, |cur| cur.max(hi)));
                }
                #[cfg(feature = "duckdb")]
                CachedFileMetadata::DuckDb {
                    table,
                    meta_store,
                    has_deletes,
                } => {
                    if *has_deletes {
                        all_valid = false;
                        break;
                    }
                    let Some((lo, hi, nc)) =
                        crate::duckdb::DuckDbFormatBridge::extract_col_int_bounds(
                            table,
                            meta_store,
                            col_idx,
                            field.data_type(),
                            vx_scalar_to_i64,
                        )
                    else {
                        all_valid = false;
                        break;
                    };
                    null_sum = null_sum.saturating_add(nc);
                    min_val = Some(min_val.map_or(lo, |cur| cur.min(lo)));
                    max_val = Some(max_val.map_or(hi, |cur| cur.max(hi)));
                }
            }
        }

        if all_valid
            && null_sum == 0
            && let (Some(lo), Some(hi)) = (min_val, max_val)
        {
            out.insert(FieldId(col_idx), (lo, hi));
        }
    }

    Arc::new(out)
}

pub(super) fn parquet_stat_to_i64(st: &ParquetColStats, dt: &DataType) -> Option<(i64, i64)> {
    match (st, dt) {
        (
            ParquetColStats::Int32(s),
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Date32
            | DataType::UInt8
            | DataType::UInt16,
        ) => Some((i64::from(*s.min_opt()?), i64::from(*s.max_opt()?))),
        (ParquetColStats::Int32(s), DataType::UInt32) => {
            let lo = u32::from_ne_bytes(s.min_opt()?.to_ne_bytes());
            let hi = u32::from_ne_bytes(s.max_opt()?.to_ne_bytes());
            Some((i64::from(lo), i64::from(hi)))
        }
        (ParquetColStats::Int64(s), DataType::Int64 | DataType::Date64) => {
            Some((*s.min_opt()?, *s.max_opt()?))
        }
        _ => None,
    }
}

pub(super) fn vx_scalar_u64(s: &Scalar) -> Option<u64> {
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
