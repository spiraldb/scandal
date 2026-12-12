//! A directory of files as one plan: [`Directory`] concatenates its files' nodes, opening those
//! no one has opened when the scan reaches them.

use std::fmt;
use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail};

use super::{FileFormat, Layout, ScanRequest};
use crate::io::ObjectSpec;
use crate::plan::{IoCx, LazyNode, Plan, RowSequence};

/// Keeps the files a directory opens while the scan runs, so the host can hand them to later
/// directories already open.
pub trait KeepOpened: Send + Sync + fmt::Debug {
    /// `file` is reusable metadata for the file at `object`, just opened.
    fn keep(&self, object: &ObjectSpec, file: &Arc<dyn LazyNode>);
}

/// Files of one type, scanned one after another: a [`Plan::RowSequence`] of their nodes.
///
/// An opened file is its format's node. A file no one has opened is a small node that opens it
/// through its format when the scan reaches it, rejects it unless it has the directory's type,
/// and expands it. A concatenation rather than a [`crate::plan::PartitionSource`], because a
/// sequence must know every child's exact rows and plan it synchronously, and an unopened file
/// knows neither without reading.
///
/// The directory lists nothing: the host lists the files (and, for hive partitioning, would
/// attach each file's partition values) and the directory plans what it is given.
#[derive(Debug)]
pub struct Directory {
    dtype: DType,
    files: Vec<Arc<dyn LazyNode>>,
    unopened_rows: u64,
    check_types: bool,
}

impl Directory {
    /// An empty directory of files of type `dtype`.
    #[must_use]
    pub const fn new(dtype: DType) -> Self {
        Self {
            dtype,
            files: Vec::new(),
            unopened_rows: 0,
            check_types: true,
        }
    }

    /// Allow different physical schemas for opened files and subsequent deferred opens.
    /// The host must use [`Self::into_plan`] and resolve each file against the table schema.
    #[must_use]
    pub const fn accepting_other_types(mut self) -> Self {
        self.check_types = false;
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
            object,
            format,
            dtype: self.dtype.clone(),
            rows: self.unopened_rows,
            check_type: self.check_types,
        });
        self.files.push(file);
        self
    }

    /// Freeze a homogeneous snapshot of reusable metadata without opening files.
    pub fn into_layout(self) -> VortexResult<Layout> {
        if !self.check_types {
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
        let root = if self.check_types {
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
struct UnopenedFile {
    object: ObjectSpec,
    format: Arc<dyn FileFormat>,
    dtype: DType,
    /// The rows the file is expected to hold, until it is open.
    rows: u64,
    /// Whether to reject the file unless it has the directory's type.
    check_type: bool,
}

impl UnopenedFile {
    async fn open_and_expand(
        &self,
        request: &ScanRequest,
        io: &mut IoCx<'_>,
    ) -> VortexResult<Arc<Plan>> {
        let file = self.format.open(&self.object, io).await?;
        if self.check_type && file.dtype() != &self.dtype {
            vortex_bail!(
                "{} has type {}, which does not match the directory's type {}",
                self.object.identity.location,
                file.dtype(),
                self.dtype,
            );
        }
        if let Some(keep) = &request.keep_opened
            && file.is_reusable_metadata()
        {
            keep.keep(&self.object, &file);
        }
        if request.folds_from(file.as_ref()) {
            return Ok(Arc::new(Plan::Lazy(file)));
        }
        // Only the format knows which physical rows survived expansion and in
        // what order. A directory cannot reattach the original file's zones.
        file.expand(request, io).await
    }
}

impl LazyNode for UnopenedFile {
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
        self.open_and_expand(request, io).boxed()
    }
}

#[cfg(test)]
mod tests;
