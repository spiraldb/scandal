//! A directory of files as one plan: [`Directory`] concatenates its files' nodes, opening those
//! no one has opened when the scan reaches them.

use std::fmt;
use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail};

use super::{FileFormat, FilePlan, Layout, ScanRequest};
use crate::io::ObjectSpec;
use crate::plan::{IoCx, LazyNode, Plan};

/// Keeps the files a directory opens while the scan runs, so the host can hand them to later
/// directories already open.
pub trait KeepOpened: Send + Sync + fmt::Debug {
    /// `file` is the node of the file at `object`, just opened.
    fn keep(&self, object: &ObjectSpec, file: &Arc<dyn LazyNode>);
}

/// Files of one type, scanned one after another: a [`Plan::Concat`] of their nodes.
///
/// An opened file is its format's node. A file no one has opened is a small node that opens it
/// through its format when the scan reaches it, rejects it unless it has the directory's type,
/// and expands it. A concatenation rather than a [`crate::plan::PlanSequence`], because a
/// sequence must know every child's exact rows and plan it synchronously, and an unopened file
/// knows neither without reading.
///
/// The directory lists nothing: the host lists the files (and, for hive partitioning, would
/// attach each file's partition values) and the directory plans what it is given.
#[derive(Debug)]
pub struct Directory {
    dtype: DType,
    files: Vec<Entry>,
    unopened_rows: u64,
    keep: Option<Arc<dyn KeepOpened>>,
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
            keep: None,
            check_types: true,
        }
    }

    /// Lets each file added unopened after this have a type other than the directory's: for a
    /// host that rebinds each file's plan to its file's own type rather than trusting the
    /// directory's.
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

    /// For [`Self::into_plan`], hands each subsequently added unopened file to `keep`
    /// when the scan opens it. [`Self::into_layout`] drops this host binding.
    #[must_use]
    pub fn keeping_opened(mut self, keep: Arc<dyn KeepOpened>) -> Self {
        self.keep = Some(keep);
        self
    }

    /// Adds reusable file metadata from [`FileFormat::open`]. The node must satisfy that
    /// method's lifetime contract, including independence from the opening scheduler.
    #[must_use]
    pub fn opened(mut self, file: Arc<dyn LazyNode>) -> Self {
        self.files.push(Entry::Metadata(file));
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
        self.files.push(match &self.keep {
            Some(keep) => Entry::Kept(KeptFile {
                file,
                keep: Arc::clone(keep),
            }),
            None => Entry::Metadata(file),
        });
        self
    }

    /// Freezes the file list without opening any files or retaining host callbacks.
    /// Fails if an opened node did not opt in to cross-host reuse.
    pub fn into_layout(self) -> VortexResult<Layout> {
        Layout::from_files(self.dtype, self.files.into_iter().map(Entry::metadata))
    }

    /// Builds a plan with the per-file callbacks supplied to [`Self::keeping_opened`].
    #[must_use]
    pub fn into_plan(self) -> Arc<Plan> {
        Layout::file_root(self.dtype, self.files.into_iter().map(Entry::bound))
    }
}

#[derive(Debug)]
enum Entry {
    Metadata(Arc<dyn LazyNode>),
    Kept(KeptFile),
}

impl Entry {
    fn metadata(self) -> Arc<dyn LazyNode> {
        match self {
            Self::Metadata(file) => file,
            Self::Kept(bound) => bound.file,
        }
    }

    fn bound(self) -> Arc<dyn LazyNode> {
        match self {
            Self::Metadata(file) => file,
            Self::Kept(bound) => Arc::new(bound),
        }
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
        keep: Option<&dyn KeepOpened>,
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
        if let Some(keep) = keep {
            keep.keep(&self.object, &file);
        }
        if request.folds_from(file.as_ref()) {
            return Ok(Arc::new(Plan::Lazy(file)));
        }
        let plan = file.expand(request, io).await?;
        // The caller asked for finest zones, which the file it cannot see answers: unless its
        // plan already does, the plan answers them from the file.
        if request.needs.finest_zones.is_empty() || matches!(plan.as_ref(), Plan::Lazy(_)) {
            return Ok(plan);
        }
        Ok(FilePlan {
            zones: Some(file),
            ..FilePlan::new(plan)
        }
        .into_plan(request))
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
        self.open_and_expand(request, io, request.keep_opened.as_deref())
            .boxed()
    }
}

/// Compatibility binding for hosts that still pass a plan directly to the scan.
#[derive(Debug)]
struct KeptFile {
    file: Arc<UnopenedFile>,
    keep: Arc<dyn KeepOpened>,
}

impl LazyNode for KeptFile {
    fn row_count(&self) -> u64 {
        self.file.row_count()
    }

    fn dtype(&self) -> &DType {
        self.file.dtype()
    }

    fn expand<'a>(
        &'a self,
        request: &'a ScanRequest,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        self.file
            .open_and_expand(request, io, Some(self.keep.as_ref()))
            .boxed()
    }
}

#[cfg(test)]
mod tests;
