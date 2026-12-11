//! The declarative file-format API: the one interface between file formats and host engines.
//!
//! A format crate (`scandal-parquet`, `scandal-vortex`, ...) implements [`FileFormat`]; a host
//! engine (`scandal-datafusion`, `scandal-duckdb`) only ever talks to these traits. Engine-specific
//! optimizer rules never inspect a footer: they ask [`FileMetadata`] plan-time questions, posed as
//! Vortex aggregate functions ([`FileMetadata::summarize`]), and express what they decided as a
//! [`FileScanRequest`], which the format turns into a [`Plan`].
//!
//! The lifecycle has two phases:
//!
//! 1. **Open** ([`FileFormat::open`]), once per file and cacheable across queries: read the footer
//!    through the sans-IO [`IoCx`] and keep whatever metadata later questions need. The result holds
//!    no [`ObjectId`], because object ids belong to one query's scheduler.
//! 2. **Plan** ([`FileMetadata::plan`]), once per file per query: build the file's [`Plan`] for a
//!    [`FileScanRequest`], pruning with the request's conjuncts and honouring its [`ScanHints`].
//!
//! Every method answers from metadata already in memory except the two that take an [`IoCx`]; the
//! sync ones run inside engine optimizer rules, which cannot wait for I/O.

mod request;

use std::fmt;
use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

pub use self::request::{FileScanRequest, OrderedScanHint, ScanHints, ZoneOrderHint};
use crate::io::ObjectId;
use crate::plan::{AggRequest, IoCx, Plan};

/// A file format: opens files and plans scans of them.
pub trait FileFormat: Send + Sync + fmt::Debug + 'static {
    /// Short name, such as `"parquet"` or `"vortex"`.
    fn name(&self) -> &'static str;

    /// File extension without the dot, such as `"parquet"`.
    fn extension(&self) -> &'static str;

    /// Reads the metadata of the file registered as `object` on `io`'s scheduler.
    fn open<'a>(
        &'a self,
        object: ObjectId,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<dyn FileMetadata>>>;
}

/// An opened file's metadata, cached across queries.
pub trait FileMetadata: Send + Sync + fmt::Debug + 'static {
    /// The file's rows, a struct.
    fn dtype(&self) -> &DType;

    /// Number of rows in the file.
    fn row_count(&self) -> u64;

    /// Answers a whole-file aggregate (`min`, `max`, `null_count`, `count`, ...) from metadata, or
    /// `None` when the metadata cannot answer it exactly.
    fn summarize(&self, request: &AggRequest) -> Option<Scalar>;

    /// Plans this query's scan of the file, whose reads go to `object` on `io`'s scheduler.
    fn plan<'a>(
        &'a self,
        object: ObjectId,
        request: &'a FileScanRequest,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<FilePlan>>;
}

/// A file's scan plan and what planning it pruned.
#[derive(Clone, Debug)]
pub struct FilePlan {
    /// The plan to scan.
    pub plan: Arc<Plan>,
    /// Zones the request's dynamic conjuncts pruned while planning, for scan telemetry.
    pub dynamic_zones_pruned: u64,
}

impl FilePlan {
    /// A plan that pruned nothing.
    #[must_use]
    pub const fn new(plan: Arc<Plan>) -> Self {
        Self {
            plan,
            dynamic_zones_pruned: 0,
        }
    }
}
