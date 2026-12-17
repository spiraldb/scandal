//! A directory of files as one plan: [`Directory`] concatenates its files' nodes, opening those
//! no one has opened when the scan reaches them.

mod catalog;
pub use catalog::FileCatalog;

use std::fmt;
use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::{DirectorySnapshot, ExpansionRequest, FileFormat, PlanPart};
use crate::io::ObjectSpec;
use crate::plan::{
    ExpansionScope, IoContext, LazyNode, MetadataSource, PartitionSequence, Plan, SchemaEvolution,
    SchemaProjection,
};

/// Keeps the files a directory opens while the scan runs, so the host can hand them to later
/// directories already open.
pub trait FileMetadataSink: Send + Sync + fmt::Debug {
    /// `file` is reusable metadata for the file at `object`, just opened.
    fn record(&self, object: &ObjectSpec, file: &Arc<dyn LazyNode>);
}

/// How each newly opened file relates to its declared table schema.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FileSchemaPolicy {
    /// Every file must expose exactly the table type.
    Exact,
    /// Resolve fields by name, with checked widening and nullable defaults.
    Resolve,
    /// Apply field identities and initial defaults after opening the physical file.
    Evolve(Arc<SchemaEvolution>),
}

impl FileSchemaPolicy {
    /// Bind a physical file to its table schema without retaining it in a directory.
    pub fn project(
        &self,
        table: &DType,
        file: Arc<dyn LazyNode>,
    ) -> VortexResult<Arc<dyn LazyNode>> {
        self.resolve(table, file, None, None)
    }

    /// Bind externally resolved physical IDs (for example from an explicit
    /// table name mapping). Supply one entry per physical field. A `None` entry
    /// explicitly excludes a physical field from ID resolution.
    pub fn project_with_field_ids(
        &self,
        table: &DType,
        file: Arc<dyn LazyNode>,
        ids: &[Option<i32>],
    ) -> VortexResult<Arc<dyn LazyNode>> {
        if !matches!(self, Self::Evolve(schema) if schema.fields().iter().all(|f|f.field_id.is_some()))
        {
            vortex_bail!("explicit field IDs require a target schema with complete identities");
        }
        self.resolve(table, file, None, Some(ids))
    }

    fn resolve(
        &self,
        table: &DType,
        file: Arc<dyn LazyNode>,
        retain: Option<(&dyn FileMetadataSink, &ObjectSpec)>,
        ids: Option<&[Option<i32>]>,
    ) -> VortexResult<Arc<dyn LazyNode>> {
        let projection = match self {
            Self::Exact if file.dtype() != table => {
                vortex_bail!(
                    "file has type {}, which does not match the directory's type {table}",
                    file.dtype()
                )
            }
            Self::Exact => None,
            Self::Resolve => SchemaProjection::try_new(table, file.dtype())?,
            Self::Evolve(schema) => {
                if file.metadata_source().is_some() {
                    vortex_bail!("field IDs must be resolved on opened physical metadata");
                }
                if schema.table_dtype() != table {
                    vortex_bail!("evolution schema does not match directory");
                }
                if let Some(ids) = ids {
                    let mappings = schema.resolve_fields(file.dtype(), Some(ids), true)?;
                    SchemaProjection::from_mappings(table, file.dtype(), mappings)
                } else {
                    SchemaProjection::resolve(schema, file.dtype(), file.field_ids().as_deref())?
                }
            }
        };
        // Cache only validated physical metadata. Another directory may
        // resolve this file against a different table schema.
        if let Some((sink, object)) = retain
            && file.is_reusable_metadata()
        {
            sink.record(object, &file);
        }
        Ok(match projection {
            Some(projection) => projection.project_node(file),
            None => file,
        })
    }
}

/// Files in scan order. A stored descriptor may still need to fetch its
/// footer before it knows its extent or physical schema.
///
/// The directory lists nothing: the host lists the files (and, for hive partitioning, would
/// attach each file's partition values) and the directory plans what it is given.
#[derive(Debug)]
pub struct Directory {
    dtype: DType,
    files: Vec<VortexResult<Arc<Plan>>>,
    unopened_rows: u64,
    schema: FileSchemaPolicy,
}

impl Directory {
    /// An empty directory of files of type `dtype`.
    #[must_use]
    pub const fn new(dtype: DType) -> Self {
        Self {
            dtype,
            files: Vec::new(),
            unopened_rows: 0,
            schema: FileSchemaPolicy::Exact,
        }
    }

    /// Resolve each file against the table type as soon as its metadata is
    /// available, whether supplied at registration or opened during the scan.
    #[must_use]
    pub fn resolving(dtype: DType) -> Self {
        Self {
            schema: FileSchemaPolicy::Resolve,
            ..Self::new(dtype)
        }
    }

    /// Bind field IDs and defaults after opening each physical file. The
    /// metadata sink retains the original file, never the table-specific view.
    #[must_use]
    pub fn evolving(schema: SchemaEvolution) -> Self {
        let mut directory = Self::new(schema.table_dtype().clone());
        directory.schema = FileSchemaPolicy::Evolve(Arc::new(schema));
        directory
    }

    /// Estimates each file added unopened after this at `rows` rows, until it is open.
    #[must_use]
    pub const fn with_unopened_rows(mut self, rows: u64) -> Self {
        self.unopened_rows = rows;
        self
    }

    /// Validate an opened file and expose its metadata in table coordinates.
    /// Use this before consulting statistics during registration, even for files
    /// that may subsequently be discarded. Matching schemas retain the same node.
    pub fn resolve_file(&self, file: Arc<dyn LazyNode>) -> VortexResult<Arc<dyn LazyNode>> {
        self.schema.resolve(&self.dtype, file, None, None)
    }

    /// Add opened metadata or a transient file node. Only reusable metadata
    /// from [`FileFormat::open`] can enter a [`DirectorySnapshot`].
    #[must_use]
    pub fn opened(mut self, file: Arc<dyn LazyNode>) -> Self {
        // Validate opened files here. Unopened descriptors instead carry
        // this directory's policy to the point where their metadata arrives.
        self.files.push(
            self.resolve_file(file)
                .map(|file| Arc::new(Plan::Lazy(file))),
        );
        self
    }

    /// Adds the file at `object`, read through `format`, which no one has opened.
    #[must_use]
    pub fn unopened(mut self, object: ObjectSpec, format: Arc<dyn FileFormat>) -> Self {
        let file = Arc::new(UnopenedFile {
            source: FileSource::Known(object, format),
            dtype: self.dtype.clone(),
            rows: self.unopened_rows,
            schema: self.schema.clone(),
        });
        self.files.push(Ok(Arc::new(Plan::Lazy(file))));
        self
    }

    /// Freeze a homogeneous snapshot of reusable metadata without opening files.
    pub fn into_snapshot(self) -> VortexResult<DirectorySnapshot> {
        let file_count = self.files.len();
        let root = self.into_plan()?;
        root.require_restartable()?;
        Ok(DirectorySnapshot::from_directory(root, file_count))
    }

    /// Build a direct root, including transient nodes that cannot outlive this execution.
    pub fn into_plan(self) -> VortexResult<Arc<Plan>> {
        let children = self.files.into_iter().collect::<VortexResult<_>>()?;
        let root = Plan::try_from_partitions(self.dtype, children)?;
        // A single file owns its delete coordinates and can answer summaries directly.
        if let Plan::Concat(PartitionSequence::Stored(files)) = root.as_ref()
            && let [file] = &files[..]
        {
            return Ok(Arc::clone(file));
        }
        Ok(root)
    }
}

/// A file of a directory no scan has opened.
#[derive(Debug)]
enum FileSource {
    Known(ObjectSpec, Arc<dyn FileFormat>),
    Catalog(Arc<dyn FileCatalog>, usize),
}

#[derive(Debug)]
struct UnopenedFile {
    source: FileSource,
    dtype: DType,
    /// The rows the file is expected to hold, until it is open.
    rows: u64,
    schema: FileSchemaPolicy,
}

impl UnopenedFile {
    async fn load_metadata(
        &self,
        sink: Option<&dyn FileMetadataSink>,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Arc<dyn LazyNode>> {
        let descriptor;
        let (object, format) = match &self.source {
            FileSource::Known(object, format) => (object, format),
            FileSource::Catalog(catalog, ordinal) => {
                descriptor = catalog.file(*ordinal)?;
                (&descriptor.0, &descriptor.1)
            }
        };
        // Make the route available even to custom openers that only know
        // how to look up an existing identity on the scheduler.
        io.bind_object(object)?;
        let file = format.open(object, io).await?;
        if file.metadata_source().is_some()
            || file.expansion_scope() != ExpansionScope::Independent
            || file.resident_plan().is_some()
        {
            vortex_bail!(
                "{}: expected self-contained file metadata",
                object.identity.location
            );
        }
        self.schema
            .resolve(&self.dtype, file, sink.map(|sink| (sink, object)), None)
            .map_err(|err| vortex_err!("{}: {err}", object.identity.location))
    }

    async fn open_and_expand(
        &self,
        request: &ExpansionRequest,
        io: &mut IoContext<'_>,
    ) -> VortexResult<(Arc<Plan>, Option<u64>)> {
        let file = self
            .load_metadata(request.file_metadata_sink.as_deref(), io)
            .await?;
        request.validate_delete_support(file.as_ref())?;
        // Preserve the original physical extent for consumers collecting
        // placed parts. Open-time pruning can change the expanded length.
        let rows = file.row_domain().exact_rows();
        let plan = if request.can_answer_from_metadata(file.as_ref()) {
            Arc::new(Plan::Lazy(file))
        } else {
            request.expand_checked(file.as_ref(), io).await?
        };
        Ok((plan, rows))
    }
}

impl MetadataSource for UnopenedFile {
    fn load<'a>(
        &'a self,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<dyn LazyNode>>> {
        self.load_metadata(io.file_metadata_sink.map(Arc::as_ref), io)
            .boxed()
    }
}

impl LazyNode for UnopenedFile {
    fn metadata_source(&self) -> Option<&dyn MetadataSource> {
        Some(self)
    }
    fn accepts_root_deletes(&self) -> bool {
        true
    }

    fn is_reusable_metadata(&self) -> bool {
        true
    }

    fn row_domain(&self) -> crate::RowDomain {
        crate::RowDomain::Estimated(self.rows)
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        async move { Ok(self.open_and_expand(request, io).await?.0) }.boxed()
    }

    fn expand_parts<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> Option<BoxFuture<'a, VortexResult<Vec<PlanPart>>>> {
        Some(
            async move {
                let (plan, Some(rows)) = self.open_and_expand(request, io).await? else {
                    vortex_bail!("file did not establish its physical extent during open");
                };
                Ok(vec![PlanPart::whole(plan, rows)])
            }
            .boxed(),
        )
    }
}

#[cfg(test)]
mod tests;
