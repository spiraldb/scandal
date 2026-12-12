//! A directory of files as one plan: [`Directory`] concatenates its files' nodes, opening those
//! no one has opened when the scan reaches them.

mod catalog;
pub use catalog::FileCatalog;

use std::fmt;
use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail};

use super::{FileFormat, Layout, PlanPart, ScanRequest};
use crate::io::ObjectSpec;
use crate::plan::{FileDiscovery, FileProjection, IoCx, LazyNode, Plan, RowSequence};

/// Keeps the files a directory opens while the scan runs, so the host can hand them to later
/// directories already open.
pub trait KeepOpened: Send + Sync + fmt::Debug {
    /// `file` is reusable metadata for the file at `object`, just opened.
    fn keep(&self, object: &ObjectSpec, file: &Arc<dyn LazyNode>);
}

/// How each newly opened file relates to its declared table schema.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FileSchema {
    /// Every file must expose exactly the table type.
    Exact,
    /// Resolve fields by name, with checked widening and nullable defaults.
    Resolve,
}

/// Files in scan order. A stored descriptor may still need to fetch its
/// footer before it knows its extent or physical schema.
///
/// The directory lists nothing: the host lists the files (and, for hive partitioning, would
/// attach each file's partition values) and the directory plans what it is given.
#[derive(Debug)]
pub struct Directory {
    dtype: DType,
    files: Vec<Arc<dyn LazyNode>>,
    unopened_rows: u64,
    schema: Option<FileSchema>,
}

impl Directory {
    /// An empty directory of files of type `dtype`.
    #[must_use]
    pub const fn new(dtype: DType) -> Self {
        Self {
            dtype,
            files: Vec::new(),
            unopened_rows: 0,
            schema: Some(FileSchema::Exact),
        }
    }

    /// Resolve each unopened file against the supplied table type before
    /// it participates in a scan. Already opened nodes must expose that type.
    #[must_use]
    pub fn resolving(dtype: DType) -> Self {
        Self {
            schema: Some(FileSchema::Resolve),
            ..Self::new(dtype)
        }
    }

    /// Allow different physical schemas for opened files and subsequent deferred opens.
    /// The host must use [`Self::into_plan`] and resolve each file against the table schema.
    #[must_use]
    pub const fn accepting_other_types(mut self) -> Self {
        self.schema = None;
        self
    }

    /// Estimates each file added unopened after this at `rows` rows, until it is open.
    #[must_use]
    pub const fn with_unopened_rows(mut self, rows: u64) -> Self {
        self.unopened_rows = rows;
        self
    }

    /// Add opened metadata or a transient file node. Only reusable metadata
    /// from [`FileFormat::open`] can enter a [`Layout`].
    #[must_use]
    pub fn opened(mut self, file: Arc<dyn LazyNode>) -> Self {
        self.files.push(file);
        self
    }

    /// Adds the file at `object`, read through `format`, which no one has opened.
    #[must_use]
    pub fn unopened(mut self, object: ObjectSpec, format: Arc<dyn FileFormat>) -> Self {
        let file = Arc::new(UnopenedFile {
            source: FileSource::Known(object, format),
            dtype: self.dtype.clone(),
            rows: self.unopened_rows,
            schema: self.schema,
        });
        self.files.push(file);
        self
    }

    /// Freeze a homogeneous snapshot of reusable metadata without opening files.
    pub fn into_layout(self) -> VortexResult<Layout> {
        if self.schema.is_none() {
            vortex_bail!("a directory requiring per-file schema resolution needs a direct plan");
        }
        if self.files.iter().any(|file| !file.is_reusable_metadata()) {
            vortex_bail!("layout requires reusable metadata, found an execution-bound node");
        }
        let file_count = self.files.len();
        Ok(Layout::from_directory(self.into_plan()?, file_count))
    }

    /// Build a direct root, including transient nodes that cannot outlive this execution.
    pub fn into_plan(self) -> VortexResult<Arc<Plan>> {
        let children = self
            .files
            .into_iter()
            .map(|file| Arc::new(Plan::Lazy(file)))
            .collect();
        let root = if self.schema.is_some() {
            Plan::try_from_partitions(self.dtype, children)?
        } else {
            Plan::try_partitions_for_rebinding(self.dtype, children)?
        };
        // A single file owns its delete coordinates and can answer summaries directly.
        if let Plan::RowSequence(RowSequence::Stored(files)) = root.as_ref()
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
    schema: Option<FileSchema>,
}

impl UnopenedFile {
    async fn open_metadata(
        &self,
        keep: Option<&dyn KeepOpened>,
        io: &mut IoCx<'_>,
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
        if file.discovery().is_some() {
            vortex_bail!(
                "format returned an unopened descriptor for {}",
                object.identity.location
            );
        }
        if self.schema == Some(FileSchema::Exact) && file.dtype() != &self.dtype {
            vortex_bail!(
                "{} has type {}, which does not match the directory's type {}",
                object.identity.location,
                file.dtype(),
                self.dtype,
            );
        }
        if let Some(keep) = keep
            && file.is_reusable_metadata()
        {
            keep.keep(object, &file);
        }
        if self.schema == Some(FileSchema::Resolve)
            && let Some(projection) = FileProjection::try_new(&self.dtype, file.dtype())?
        {
            return Ok(Arc::new(ProjectedFile {
                table: self.dtype.clone(),
                file,
                projection,
            }));
        }
        Ok(file)
    }

    async fn open_and_expand(
        &self,
        request: &ScanRequest,
        io: &mut IoCx<'_>,
    ) -> VortexResult<(Arc<Plan>, Option<u64>)> {
        let file = self
            .open_metadata(request.keep_opened.as_deref(), io)
            .await?;
        // Preserve the original physical extent for consumers collecting
        // placed parts. Open-time pruning can change the expanded length.
        let rows = file.has_exact_row_count().then(|| file.row_count());
        let plan = if request.folds_from(file.as_ref()) {
            Arc::new(Plan::Lazy(file))
        } else {
            file.expand(request, io).await?
        };
        Ok((plan, rows))
    }
}

impl FileDiscovery for UnopenedFile {
    fn open<'a>(
        &'a self,
        keep: Option<&'a dyn KeepOpened>,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<dyn LazyNode>>> {
        self.open_metadata(keep, io).boxed()
    }
}

impl LazyNode for UnopenedFile {
    fn discovery(&self) -> Option<&dyn FileDiscovery> {
        self.schema.map(|_| self as &dyn FileDiscovery)
    }

    fn is_reusable_metadata(&self) -> bool {
        true
    }

    fn row_count(&self) -> u64 {
        self.rows
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn expand<'a>(
        &'a self,
        request: &'a ScanRequest,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        async move { Ok(self.open_and_expand(request, io).await?.0) }.boxed()
    }

    fn expand_parts<'a>(
        &'a self,
        request: &'a ScanRequest,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<PlanPart>>> {
        async move {
            let (plan, Some(rows)) = self.open_and_expand(request, io).await? else {
                vortex_bail!("file did not establish its physical extent during open");
            };
            Ok(vec![PlanPart::whole(plan, rows)])
        }
        .boxed()
    }
}

/// Only a changed schema needs an adapter. Physical column ordinals,
/// summaries and cache keys cannot be forwarded as table-level facts.
#[derive(Debug)]
struct ProjectedFile {
    table: DType,
    file: Arc<dyn LazyNode>,
    projection: Arc<FileProjection>,
}

impl LazyNode for ProjectedFile {
    fn is_unopened_file(&self) -> bool {
        false
    }

    fn is_reusable_metadata(&self) -> bool {
        self.file.is_reusable_metadata()
    }

    fn row_count(&self) -> u64 {
        self.file.row_count()
    }

    fn has_exact_row_count(&self) -> bool {
        self.file.has_exact_row_count()
    }

    fn dtype(&self) -> &DType {
        &self.table
    }

    fn expand<'a>(
        &'a self,
        request: &'a ScanRequest,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        request
            .expand_projected_file(&self.table, &self.file, &self.projection, io)
            .boxed()
    }
}

#[cfg(test)]
mod tests;
