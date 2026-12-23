//! Read-only rectangular Lance v2 files. Scandal owns selection, projection and physical
//! I/O. Lance supplies the exact page grammar and range decoder.
//! The host drives page reads and batch decompression.
//!
//! Projection granularity is a top-level field including its nested leaves.
//! Column metadata is decoded on first demand. The codec handles sparse row
//! runs and may fetch shared dictionaries and repetition levels.

mod bridge;
mod cache;
mod decode;
mod io;
mod legacy;
mod metadata;

use futures::future::BoxFuture;
use lance_core::datatypes::Schema;
use lance_encoding::{
    EncodingsIo,
    decoder::{ColumnInfo, SchedulerContext},
};
use lance_file::{version::ConcreteFileVersion, versions};
use scandal::{
    RowDomain,
    format::{ExpansionRequest, FileFormat, FooterLayout},
    io::{ObjectId, ObjectSpec},
    plan::{
        AggRequest, AsyncLeafNode, FieldMask, FieldMaskExt, FieldSource, IoContext, LazyNode, Plan,
        RowSet,
    },
};
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU32,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
};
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
        io: &mut IoContext<'_>,
    ) -> VortexResult<Arc<LanceFile>> {
        let (directory, _) = Directory::open(io.bind_object(object)?, io).await?;
        LanceFile::new(
            object,
            Arc::new(directory),
            fields.iter().copied().filter(|(id, _)| *id >= 0),
            schema,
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
        )
    }
}

// Lance numbers projected columns locally from zero. Give every opened
// schema mapping its own namespace, including reopens of the same path.
static NEXT_OPEN: AtomicU64 = AtomicU64::new(0);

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
        self.bound_column(index, io.bind_object(&self.object)?)
    }

    fn bound_column(&self, index: usize, object: ObjectId) -> VortexResult<Arc<dyn AsyncLeafNode>> {
        let field = self
            .fields
            .get(index)
            .ok_or_else(|| vortex_err!("Missing Lance field {index}"))?;
        Ok(Arc::new(Column {
            object,
            directory: Arc::clone(&self.directory),
            field: Arc::clone(field),
        }))
    }

    fn new(
        object: &ObjectSpec,
        directory: Arc<Directory>,
        mapping: impl Iterator<Item = (i32, i32)>,
        schema: &Schema,
    ) -> VortexResult<Arc<Self>> {
        let dtype = schema_dtype(schema)?;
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
        let open = NEXT_OPEN
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map_err(|_| vortex_err!("Lance cache namespace exhausted"))?;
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
            let bridge = Arc::new(bridge::ColumnBridge::try_new(&projection.schema)?);
            fields.push(Arc::new(Field {
                schema: projection.schema,
                indices: projection.column_indices,
                dtype,
                bridge,
                metadata: OnceLock::new(),
                cache_prefix: format!("{open}/{ordinal}"),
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
            Ok(Arc::new(Plan::Struct {
                row_count: self.directory.rows,
                fields: Arc::new(Bound {
                    object,
                    file: self.clone(),
                }),
            }))
        })
    }
}

#[derive(Debug)]
struct Bound {
    object: ObjectId,
    file: LanceFile,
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
                Ok((
                    i,
                    Arc::new(Plan::AsyncLeaf(self.file.bound_column(i, self.object)?)),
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
    bridge: Arc<bridge::ColumnBridge>,
    metadata: OnceLock<Vec<Arc<ColumnInfo>>>,
    cache_prefix: String,
}

#[derive(Debug)]
struct Column {
    object: ObjectId,
    directory: Arc<Directory>,
    field: Arc<Field>,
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
            if rows.is_empty() {
                return Ok(Canonical::try_empty(self.dtype())?.into_array());
            }
            vortex_ensure!(
                rows.bounds().is_some_and(|r| r.end <= self.row_count()),
                "Lance selection outside file"
            );
            let field = &self.field;
            let infos = match field.metadata.get() {
                Some(infos) => infos,
                None => {
                    let infos = self
                        .directory
                        .load(self.object, io, &field.indices, &field.schema)
                        .await?;
                    field.metadata.get_or_init(|| infos)
                }
            };
            let plan = io.plan_decodes(rows.len(), &field.dtype, NonZeroU32::MAX);
            let cache = cache::Pages::column(io.scheduler(), &field.cache_prefix);
            let reads: Arc<dyn EncodingsIo> = Arc::new(io::Reads::new(
                io.child_scope(),
                self.object,
                self.directory.data_end,
            ));
            let mut batches = Vec::new();
            // Lance stages page requests while scheduling. Finish each window
            // before asking Scandal how many rows it can admit next.
            for (ranges, count, window) in plan.windows(rows) {
                let reads = Arc::clone(&reads);
                let cache = Arc::clone(&cache);
                let decoded = if self.directory.version == ConcreteFileVersion::V2_0 {
                    legacy::decode(
                        &field.schema,
                        infos.clone(),
                        &ranges,
                        count,
                        reads,
                        cache,
                        io,
                        window,
                    )
                    .await?
                } else {
                    let context = SchedulerContext::new(reads, cache);
                    decode::structural(
                        &field.schema,
                        infos.clone(),
                        &ranges,
                        count,
                        context,
                        io,
                        window,
                    )
                    .await?
                };
                if batches.is_empty() {
                    batches = decoded;
                } else {
                    batches.extend(decoded);
                }
            }
            let expected = rows.len();
            let bridge = Arc::clone(&field.bridge);
            io.compute(move |ctx| {
                let first = batches
                    .first()
                    .ok_or_else(|| vortex_err!("Lance returned no rows"))?;
                let combined;
                let batch = if batches.len() == 1 {
                    first
                } else {
                    combined = arrow58::compute::concat_batches(&first.schema(), &batches)
                        .map_err(external)?;
                    &combined
                };
                vortex_ensure!(
                    batch.num_rows() as u64 == expected,
                    "Lance row count mismatch"
                );
                bridge::import(batch, &bridge, ctx.session())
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
