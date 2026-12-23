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
    format::{ExpansionRequest, FileFormat, FooterLayout},
    io::{ObjectId, ObjectIdentity, ObjectSpec},
    plan::{
        AggRequest, AsyncLeafNode, FieldMask, FieldMaskExt, FieldSource, IoContext, LazyNode, Plan,
        RowSet,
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

pub use bridge::schema_dtype;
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
    ) -> BoxFuture<'a, VortexResult<Arc<dyn LazyNode>>> {
        Box::pin(async move { Ok(self.open_file(object, io).await? as Arc<dyn LazyNode>) })
    }
}

impl LanceFormat {
    /// Bind physical columns to a snapshot's stable field IDs, including renames and drops.
    pub async fn open_fragment_file(
        &self,
        object: &ObjectSpec,
        fields: &[(i32, i32)],
        schema: &Schema,
        dtype: Option<DType>,
        cache: Option<&LanceCache>,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Arc<LanceFile>> {
        let (directory, _) = Directory::open(io.bind_object(object)?, io).await?;
        let session_cache;
        let root_cache = match cache {
            Some(cache) => cache,
            None => {
                session_cache = session_lance_cache(io);
                &session_cache.0
            }
        };
        LanceFile::new(
            object,
            Arc::new(directory),
            fields.iter().copied().filter(|(id, _)| *id >= 0),
            schema,
            dtype,
            root_cache,
        )
    }

    pub async fn open_file(
        &self,
        object: &ObjectSpec,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Arc<LanceFile>> {
        let (directory, schema) = Directory::open(io.bind_object(object)?, io).await?;
        let (ids, columns) = versions::data_file_columns(directory.version, &schema);
        let session_cache = session_lance_cache(io);
        LanceFile::new(
            object,
            Arc::new(directory),
            ids.into_iter().zip(columns),
            &schema,
            None,
            &session_cache.0,
        )
    }
}

/// Default shared `LanceCache` capacity (128 MiB, matching Lance's native file reader)
/// so page-initialization buffers (repetition indices, miniblock metadata, dictionaries)
/// are reused across splits, files, and warm scans instead of allocating 128 MiB per file.
pub const DEFAULT_LANCE_CACHE_BYTES: usize = 128 * 1024 * 1024;

/// Target rows per Lance decode task for intra-split I/O and decode pipelining.
const LANCE_PIPELINE_BATCH_ROWS: u64 = 16_384;

/// Maximum in-flight ordered decode tasks polled concurrently per column execution.
const LANCE_DECODE_CONCURRENCY: usize = 16;

struct SharedLanceCache(LanceCache);

fn session_lance_cache(io: &IoContext<'_>) -> Arc<SharedLanceCache> {
    static KEY: OnceLock<ObjectIdentity> = OnceLock::new();
    let key = KEY.get_or_init(|| ObjectIdentity::named("scandal-lance-file::shared-cache"));
    io.metadata_cache().get_or_insert_with(key, || {
        Arc::new(SharedLanceCache(LanceCache::with_capacity(
            DEFAULT_LANCE_CACHE_BYTES,
        )))
    })
}

static NEXT_FILE_CACHE_ID: AtomicU64 = AtomicU64::new(1);

/// Physical facts and the logical field-to-column mapping, without host IDs.
#[derive(Debug, Clone)]
pub struct LanceFile {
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
        self.bound_column(
            index,
            io.bind_object(&self.object)?,
            Arc::new(OnceCell::new()),
        )
    }

    fn bound_column(
        &self,
        index: usize,
        object: ObjectId,
        metadata_load: Arc<OnceCell<Vec<Arc<ColumnInfo>>>>,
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
        }))
    }

    fn new(
        object: &ObjectSpec,
        directory: Arc<Directory>,
        mapping: impl Iterator<Item = (i32, i32)>,
        schema: &Schema,
        dtype: Option<DType>,
        root_cache: &LanceCache,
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
        let file_cache_id = NEXT_FILE_CACHE_ID.fetch_add(1, Ordering::Relaxed);
        let file_cache = root_cache.with_key_prefix(&format!("file{file_cache_id}"));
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
            // Each column is decoded with local `column_indices = 0..infos.len()`, so prefix
            // its view of the shared `LanceCache` by file and field to prevent key collisions.
            let cache = Arc::new(file_cache.with_key_prefix(&format!("f{ordinal}")));
            fields.push(Arc::new(Field {
                schema: projection.schema,
                indices: projection.column_indices,
                dtype,
                bridge: OnceLock::new(),
                metadata: OnceLock::new(),
                cache,
            }));
        }
        Ok(Arc::new(Self {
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
    fn exact_summary(&self, request: &AggRequest) -> Option<Scalar> {
        request
            .is_row_count()
            .then(|| request.try_satisfy_from_zone_stats(None, self.directory.rows, None))
            .flatten()
    }
    fn exact_summary_with_budget(
        &self,
        request: &AggRequest,
        max_summaries: usize,
    ) -> Option<Scalar> {
        (max_summaries > 0)
            .then(|| self.exact_summary(request))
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
        _: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        Box::pin(async move {
            let object = io.bind_object(&self.object)?;
            let metadata_loads = (0..self.fields.len())
                .map(|_| Arc::new(OnceCell::new()))
                .collect();
            Ok(Arc::new(Plan::Struct {
                row_count: self.directory.rows,
                fields: Arc::new(Bound {
                    object,
                    file: self.clone(),
                    metadata_loads,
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
                    )?)),
                ))
            })
            .collect()
    }
}

#[derive(Debug)]
struct Field {
    schema: Arc<Schema>,
    indices: Vec<u32>,
    dtype: DType,
    bridge: OnceLock<bridge::ColumnBridge>,
    metadata: OnceLock<Vec<Arc<ColumnInfo>>>,
    cache: Arc<LanceCache>,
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
                        let infos = self
                            .directory
                            .load(self.object, io, &field.indices, &field.schema)
                            .await?;
                        Ok(field.metadata.get_or_init(|| infos).clone())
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
                cache: Arc::clone(&field.cache),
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
