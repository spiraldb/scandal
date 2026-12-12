//! A directory of files as one plan: [`Directory`] concatenates its files' nodes, opening those
//! no one has opened when the scan reaches them.

use std::fmt;
use std::sync::Arc;

use futures::future::BoxFuture;
use futures::{FutureExt as _, StreamExt as _, TryStreamExt as _, stream};
use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail};

use super::{FileFormat, FilePlan, ScanRequest};
use crate::io::{IoScheduler, ObjectSpec};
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
    files: Vec<Arc<Plan>>,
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

    /// Hands every file opened by the scan to `keep`.
    #[must_use]
    pub fn keeping_opened(mut self, keep: Arc<dyn KeepOpened>) -> Self {
        self.keep = Some(keep);
        self
    }

    /// Adds the opened file `file`.
    #[must_use]
    pub fn opened(mut self, file: Arc<dyn LazyNode>) -> Self {
        self.files.push(Arc::new(Plan::Lazy(file)));
        self
    }

    /// Adds the file at `object`, read through `format`, which no one has opened.
    #[must_use]
    pub fn unopened(mut self, object: ObjectSpec, format: Arc<dyn FileFormat>) -> Self {
        self.files.push(Arc::new(Plan::Lazy(Arc::new(UnopenedFile {
            object,
            format,
            dtype: self.dtype.clone(),
            rows: self.unopened_rows,
            keep: self.keep.clone(),
            check_type: self.check_types,
        }))));
        self
    }

    /// The directory's plan.
    #[must_use]
    pub fn into_plan(self) -> Arc<Plan> {
        let mut files = self.files;
        match files.len() {
            0 => Arc::new(Plan::Empty { dtype: self.dtype }),
            1 => files.remove(0),
            _ => Arc::new(Plan::Concat {
                row_count: files.iter().map(|file| file.row_count()).sum(),
                dtype: self.dtype,
                children: files,
            }),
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
    keep: Option<Arc<dyn KeepOpened>>,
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
        if let Some(keep) = &self.keep {
            keep.keep(&self.object, &file);
        }
        if request.folds_from(file.as_ref()) {
            return Ok(Arc::new(Plan::Lazy(file)));
        }
        let plan = file.expand(request, io).await?;
        // The caller asked for finest zones, which the file it cannot see answers: unless its
        // plan already does, the plan answers them from the file.
        if request.hints.finest_zones.is_empty() || matches!(plan.as_ref(), Plan::Lazy(_)) {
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

impl Plan {
    /// This plan with its lazy root, or each lazy child of its root concatenation, expanded for
    /// `request` now, at most `concurrency` at a time, each on its own I/O session of `io`'s
    /// scheduler; children that expand to no rows are dropped.
    ///
    /// For a host that wants every file planned before the scan starts (to split the plan
    /// among partitions, say) rather than as workers reach each.
    pub async fn expand_files(
        self: &Arc<Self>,
        request: &ScanRequest,
        io: &mut IoCx<'_>,
        concurrency: usize,
    ) -> VortexResult<Arc<Self>> {
        match self.as_ref() {
            Self::Lazy(node) => node.expand(request, io).await,
            Self::Concat {
                dtype, children, ..
            } => {
                let scheduler = Arc::clone(io.scheduler());
                let request = ScanRequest {
                    deletes: None,
                    ..request.clone()
                };
                let expanded: Vec<Arc<Self>> = stream::iter(children.iter().cloned())
                    .map(|child| expand_child(child, request.clone(), Arc::clone(&scheduler)))
                    .buffered(concurrency.max(1))
                    .try_collect()
                    .await?;
                let mut children: Vec<Arc<Self>> = expanded
                    .into_iter()
                    .filter(|child| {
                        child.row_count() > 0 || matches!(child.as_ref(), Self::Lazy(_))
                    })
                    .collect();
                Ok(match children.len() {
                    0 => Arc::new(Self::Empty {
                        dtype: dtype.clone(),
                    }),
                    1 => children.remove(0),
                    _ => Arc::new(Self::Concat {
                        row_count: children.iter().map(|child| child.row_count()).sum(),
                        dtype: children[0].dtype().clone(),
                        children,
                    }),
                })
            }
            _ => Ok(Arc::clone(self)),
        }
    }
}

/// `child` expanded for `request` on its own session of `scheduler`, when lazy.
async fn expand_child(
    child: Arc<Plan>,
    request: ScanRequest,
    scheduler: Arc<IoScheduler>,
) -> VortexResult<Arc<Plan>> {
    let Plan::Lazy(node) = child.as_ref() else {
        return Ok(child);
    };
    let scope = scheduler.scope();
    let mut session = scheduler.session(&scope);
    let mut io = IoCx::new(&scheduler, &mut session, Some(&scope));
    node.expand(&request, &mut io).await
}

#[cfg(test)]
mod tests;
