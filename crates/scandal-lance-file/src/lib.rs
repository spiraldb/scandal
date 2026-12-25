//! Read-only rectangular Lance v2 files. Scandal owns selection, projection and physical
//! I/O. Lance supplies the exact page grammar and range decoder. Poll scans
//! in a Tokio host, as the Lance codec uses Tokio for batch decompression.
//!
//! Projection granularity is a top-level field including its nested leaves.
//! Column metadata is decoded on first demand. The codec handles sparse row
//! runs and may fetch shared dictionaries and repetition levels.

mod bridge;
mod io;
mod metadata;

use futures::{StreamExt, future::BoxFuture};
use lance_core::{cache::LanceCache, datatypes::Schema};
use lance_encoding::decoder::{
    ColumnInfo, DecoderConfig, DecoderPlugins, FilterExpression, RequestedRows,
    SchedulerDecoderConfig, schedule_and_decode,
};
use lance_file::{version::ConcreteFileVersion, versions};
use scandal::{
    RowDomain,
    format::{ExpansionRequest, FileFormat, FooterLayout, OpenedFile},
    io::{ObjectId, ObjectSpec},
    plan::{
        AsyncLeafNode, FieldMask, FieldMaskExt, FieldSource, IoContext, LazyNode, Plan, RowSet,
    },
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio::sync::OnceCell;
use vortex_array::{ArrayRef, Canonical, IntoArray, dtype::DType, scalar::Scalar};
use vortex_error::{VortexError, VortexResult, vortex_ensure, vortex_err};

pub use bridge::{arrow_schema, schema_dtype};
use metadata::Directory;

fn external(error: impl std::fmt::Display) -> VortexError {
    vortex_err!("Lance: {error}")
}

/// Self-described Lance files.
#[derive(Clone, Copy, Debug, Default)]
pub struct LanceFormat;

impl FileFormat for LanceFormat {
    fn name(&self) -> &'static str {
        "lance"
    }
    fn extension(&self) -> &'static str {
        "lance"
    }
    fn footer_layout(&self) -> Option<FooterLayout> {
        Some(metadata::LAYOUT)
    }
    fn open<'a>(
        &'a self,
        object: &'a ObjectSpec,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<OpenedFile>> {
        Box::pin(async move { OpenedFile::try_new(self.open_file(object, io).await?) })
    }
}

impl LanceFormat {
    /// Share one page-cache budget across the scan's files and fragments.
    #[must_use]
    pub fn scan_cache(request: &ExpansionRequest, io: &IoContext<'_>) -> Arc<LanceCache> {
        request.shared_cache(io, page_cache)
    }

    /// Bind physical columns to a snapshot's stable field IDs, including renames and drops.
    pub async fn open_fragment_file(
        &self,
        object: &ObjectSpec,
        fields: &[(i32, i32)],
        schema: &Schema,
        dtype: Option<DType>,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Arc<LanceFile>> {
        let (directory, _) = Directory::open(io.bind_object(object)?, io).await?;
        LanceFile::new(
            object,
            Arc::new(directory),
            fields.iter().copied().filter(|(id, _)| *id >= 0),
            schema,
            dtype,
        )
    }

    pub async fn open_file(
        &self,
        object: &ObjectSpec,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Arc<LanceFile>> {
        let (directory, schema) = Directory::open(io.bind_object(object)?, io).await?;
        let (ids, columns) = versions::data_file_columns(directory.version, &schema);
        LanceFile::new(
            object,
            Arc::new(directory),
            ids.into_iter().zip(columns),
            &schema,
            None,
        )
    }
}

/// Target rows per Lance decode task for intra-split I/O and decode pipelining.
const LANCE_PIPELINE_BATCH_ROWS: u64 = 16_384;

/// Maximum in-flight ordered decode tasks polled concurrently per column execution.
const LANCE_DECODE_CONCURRENCY: usize = 16;

fn page_cache(bytes: usize) -> LanceCache {
    if bytes == 0 {
        LanceCache::no_cache()
    } else {
        LanceCache::with_capacity(bytes)
    }
}

/// Physical facts and the logical field-to-column mapping, without host IDs
/// or scheduler-scoped caches.
#[derive(Debug, Clone)]
pub struct LanceFile {
    // The same physical object may be opened under different fragment mappings.
    namespace: u64,
    object: ObjectSpec,
    directory: Arc<Directory>,
    dtype: DType,
    fields: Arc<[Arc<Field>]>,
}

impl LanceFile {
    /// Exact version carried by the trailer, for checking manifest bindings.
    pub fn version(&self) -> ConcreteFileVersion {
        self.directory.version
    }

    /// Bind one field directly when a fragment spans multiple physical files.
    pub fn column(&self, index: usize, io: &IoContext<'_>) -> VortexResult<Arc<dyn AsyncLeafNode>> {
        self.column_with_cache(index, Arc::new(page_cache(io.decoded_cache_bytes())), io)
    }

    /// Bind one field with a cache shared across files and fields.
    pub fn column_with_cache(
        &self,
        index: usize,
        cache: Arc<LanceCache>,
        io: &IoContext<'_>,
    ) -> VortexResult<Arc<dyn AsyncLeafNode>> {
        self.bound_column(
            index,
            io.bind_object(&self.object)?,
            Arc::new(OnceCell::new()),
            &cache,
        )
    }

    fn bound_column(
        &self,
        index: usize,
        object: ObjectId,
        metadata_load: Arc<OnceCell<Vec<Arc<ColumnInfo>>>>,
        cache: &LanceCache,
    ) -> VortexResult<Arc<dyn AsyncLeafNode>> {
        let field = self
            .fields
            .get(index)
            .ok_or_else(|| vortex_err!("Missing Lance field {index}"))?;
        Ok(Arc::new(Column {
            object,
            directory: Arc::clone(&self.directory),
            field: Arc::clone(field),
            metadata_load,
            // The mini-file decoder numbers columns from zero for each field.
            // Its cache keys include neither the source file nor the field.
            cache: Arc::new(cache.with_key_prefix(&format!("{}:{index}", self.namespace))),
        }))
    }

    fn new(
        object: &ObjectSpec,
        directory: Arc<Directory>,
        mapping: impl Iterator<Item = (i32, i32)>,
        schema: &Schema,
        dtype: Option<DType>,
    ) -> VortexResult<Arc<Self>> {
        let dtype = match dtype {
            Some(dtype) => {
                vortex_ensure!(
                    dtype.as_struct_fields_opt().is_some_and(|fields| {
                        fields.nfields() == schema.fields.len()
                            && fields
                                .names()
                                .iter()
                                .zip(&schema.fields)
                                .all(|(name, field)| name.as_ref() == field.name.as_str())
                    }),
                    "Precomputed Lance dtype does not match schema"
                );
                dtype
            }
            None => schema_dtype(schema)?,
        };
        let types = dtype
            .as_struct_fields_opt()
            .ok_or_else(|| vortex_err!("Expected Lance struct"))?;
        let mut columns = BTreeMap::new();
        let mut physical = BTreeSet::new();
        for (id, index) in mapping.filter(|(_, index)| *index >= 0) {
            vortex_ensure!(
                (index as usize) < directory.columns.len()
                    && physical.insert(index)
                    && columns.insert(id as u32, index as u32).is_none(),
                "Invalid Lance mapping for field {id}"
            );
        }
        let mut fields = Vec::with_capacity(schema.fields.len());
        for (ordinal, field) in schema.fields.iter().enumerate() {
            let single = Schema {
                fields: vec![field.clone()],
                metadata: Default::default(),
            };
            let projection =
                versions::reader_projection_from_field_ids(directory.version, &single, &columns)
                    .map_err(external)?;
            let expected = versions::physical_column_count(directory.version, field);
            vortex_ensure!(
                expected > 0 && projection.column_indices.len() == expected,
                "Incomplete Lance mapping for field {}",
                field.name
            );
            let dtype = types
                .field_by_index(ordinal)
                .ok_or_else(|| vortex_err!("Missing Lance field {ordinal}"))?;
            fields.push(Arc::new(Field {
                schema: projection.schema,
                indices: projection.column_indices,
                dtype,
                bridge: OnceLock::new(),
                metadata: OnceLock::new(),
            }));
        }
        static NEXT_NAMESPACE: AtomicU64 = AtomicU64::new(1);
        Ok(Arc::new(Self {
            namespace: NEXT_NAMESPACE.fetch_add(1, Ordering::Relaxed),
            object: object.clone(),
            directory,
            dtype,
            fields: fields.into(),
        }))
    }
}

impl LazyNode for LanceFile {
    fn is_reusable_metadata(&self) -> bool {
        true
    }
    fn proves_all_rows_visible(&self) -> bool {
        true
    }
    fn row_domain(&self) -> RowDomain {
        RowDomain::Exact(self.directory.rows)
    }
    fn metadata_query(
        &self,
        request: &scandal::plan::MetadataRequest,
        max_summaries: Option<usize>,
    ) -> Option<Scalar> {
        if max_summaries == Some(0) {
            return None;
        }
        let scandal::plan::MetadataRequest::Exact(agg) = request else {
            return None;
        };
        agg.is_row_count()
            .then(|| agg.try_satisfy_from_zone_stats(None, self.directory.rows, None))
            .flatten()
    }
    fn dtype(&self) -> &DType {
        &self.dtype
    }
    fn field_ids(&self) -> Option<Vec<Option<i32>>> {
        Some(
            self.fields
                .iter()
                .map(|f| Some(f.schema.fields[0].id))
                .collect(),
        )
    }
    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        Box::pin(async move {
            let object = io.bind_object(&self.object)?;
            let metadata_loads = (0..self.fields.len())
                .map(|_| Arc::new(OnceCell::new()))
                .collect();
            let cache = LanceFormat::scan_cache(request, io);
            Ok(Arc::new(Plan::Struct {
                row_count: self.directory.rows,
                fields: Arc::new(Bound {
                    object,
                    file: self.clone(),
                    metadata_loads,
                    cache,
                }),
            }))
        })
    }
}

#[derive(Debug)]
struct Bound {
    object: ObjectId,
    file: LanceFile,
    metadata_loads: Vec<Arc<OnceCell<Vec<Arc<ColumnInfo>>>>>,
    cache: Arc<LanceCache>,
}

impl FieldSource for Bound {
    fn dtype(&self) -> &DType {
        &self.file.dtype
    }
    fn object_ids(&self) -> Option<Vec<ObjectId>> {
        Some(vec![self.object])
    }
    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        masks
            .resolve_struct_indices(self.dtype())
            .into_iter()
            .map(|i| {
                let metadata_load = self
                    .metadata_loads
                    .get(i)
                    .map(Arc::clone)
                    .ok_or_else(|| vortex_err!("Missing Lance field {i}"))?;
                Ok((
                    i,
                    Arc::new(Plan::AsyncLeaf(self.file.bound_column(
                        i,
                        self.object,
                        metadata_load,
                        &self.cache,
                    )?)),
                ))
            })
            .collect()
    }
}

#[derive(Debug)]
pub(crate) struct Field {
    pub(crate) schema: Arc<Schema>,
    pub(crate) indices: Vec<u32>,
    dtype: DType,
    bridge: OnceLock<bridge::ColumnBridge>,
    metadata: OnceLock<Vec<Arc<ColumnInfo>>>,
}

impl Field {
    fn bridge(&self) -> VortexResult<&bridge::ColumnBridge> {
        if let Some(bridge) = self.bridge.get() {
            return Ok(bridge);
        }
        let bridge = bridge::ColumnBridge::try_new(&self.schema)?;
        Ok(self.bridge.get_or_init(|| bridge))
    }
}

#[derive(Debug)]
struct Column {
    object: ObjectId,
    directory: Arc<Directory>,
    field: Arc<Field>,
    /// Expansion-scoped single-flight cell for column metadata loads; never shared across schedulers.
    metadata_load: Arc<OnceCell<Vec<Arc<ColumnInfo>>>>,
    /// Scan-scoped page cache; never retained on reusable `LanceFile` fields.
    cache: Arc<LanceCache>,
}

impl AsyncLeafNode for Column {
    fn row_count(&self) -> u64 {
        self.directory.rows
    }
    fn dtype(&self) -> &DType {
        &self.field.dtype
    }
    fn execute<'a>(
        &'a self,
        rows: &'a RowSet,
        _: &'a [FieldMask],
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<ArrayRef>> {
        Box::pin(async move {
            vortex_ensure!(
                tokio::runtime::Handle::try_current().is_ok(),
                "Lance page decode requires a Tokio host"
            );
            if rows.is_empty() {
                return Ok(Canonical::try_empty(self.dtype())?.into_array());
            }
            vortex_ensure!(
                rows.bounds().is_some_and(|r| r.end <= self.row_count()),
                "Lance selection outside file"
            );
            let field = &self.field;
            let infos = if let Some(infos) = field.metadata.get() {
                infos.clone()
            } else {
                self.metadata_load
                    .get_or_try_init(|| async {
                        if let Some(infos) = field.metadata.get() {
                            return VortexResult::Ok(infos.clone());
                        }
                        let retain = io
                            .scheduler()
                            .budget()
                            .is_none_or(|b| b.allows_file_retention());
                        let infos = self
                            .directory
                            .load(self.object, io, Arc::clone(field))
                            .await?;
                        if retain {
                            Ok(field.metadata.get_or_init(|| infos).clone())
                        } else {
                            Ok(infos)
                        }
                    })
                    .await?
                    .clone()
            };
            let config = SchedulerDecoderConfig {
                io: Arc::new(io::Reads::new(
                    io.child_scope(),
                    self.object,
                    self.directory.data_end,
                )),
                cache: Arc::clone(&self.cache),
                decoder_plugins: Arc::new(DecoderPlugins {}),
                batch_size: u32::try_from(rows.len().min(LANCE_PIPELINE_BATCH_ROWS))
                    .unwrap_or(u32::MAX),
                batch_size_bytes: None,
                decoder_config: DecoderConfig {
                    validate_on_decode: true,
                    ..Default::default()
                },
            };
            let indices = (0..u32::try_from(infos.len())?).collect();
            let requested = match rows.bounds() {
                Some(bounds) if bounds.end - bounds.start == rows.len() => {
                    RequestedRows::Ranges(vec![bounds])
                }
                _ => RequestedRows::Ranges(rows.to_runs_vec()),
            };
            let stream = schedule_and_decode(
                infos,
                requested,
                FilterExpression::no_filter(),
                indices,
                Arc::clone(&field.schema),
                config,
            )
            .await
            .map_err(external)?;
            let mut pipelined = stream
                .map(|task| task.task)
                .buffered(LANCE_DECODE_CONCURRENCY);
            let mut batches = Vec::new();
            while let Some(batch) = pipelined.next().await {
                batches.push(batch.map_err(external)?);
            }
            let expected = rows.len();
            let field = Arc::clone(field);
            io.compute(move |ctx| {
                vortex_ensure!(!batches.is_empty(), "Lance returned no rows");
                let total_rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
                vortex_ensure!(total_rows == expected, "Lance row count mismatch");
                let bridge = field.bridge()?;
                if batches.len() == 1 {
                    return bridge::import(&batches[0], bridge, ctx.session());
                }
                let combined = arrow58::compute::concat_batches(&batches[0].schema(), &batches)
                    .map_err(external)?;
                bridge::import(&combined, bridge, ctx.session())
            })
            .await
        })
    }

    fn supports_decoded_filter(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests;
