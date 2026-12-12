//! The declarative file-format API: the one interface between file formats and host engines.
//!
//! A format crate (`scandal-parquet`, `scandal-vortex`, ...) implements [`FileFormat`]; a host
//! engine (`scandal-datafusion`, `scandal-duckdb`) only ever talks to these traits. Engine-specific
//! optimizer rules never inspect a footer: they ask [`FileMetadata`] plan-time questions (whole-file
//! aggregates through [`FileMetadata::summarize`], per-zone aggregates through
//! [`FileMetadata::zone_aggregates`], all posed as Vortex aggregate functions) and express what they
//! decided as a [`FileScanRequest`], which the
//! format turns into a [`Plan`].
//!
//! The lifecycle has two phases:
//!
//! 1. **Open** ([`FileFormat::open`]), once per file and cacheable across queries: read the footer
//!    through the sans-IO [`IoCx`] and keep whatever metadata later questions need, plus what
//!    [`FileOpenOptions`] asks for. The result holds no [`ObjectId`], because object ids belong to
//!    one query's scheduler.
//! 2. **Plan** ([`FileMetadata::plan`]), once per file per query: build the file's [`Plan`] for a
//!    [`FileScanRequest`], pruning with the request's conjuncts and honouring its [`ScanHints`].
//!    Planning may read metadata open left behind (Parquet page indexes, say), but never keeps it:
//!    what the sync methods answer depends only on how the file was opened.
//!
//! Every method answers from metadata already in memory except those that take an [`IoCx`]; the
//! sync ones run inside engine optimizer rules, which cannot wait for I/O.

mod index;
mod request;
mod zones;

use std::fmt;
use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

pub use self::index::{IndexProbeCounters, IndexProbeCounts};
pub use self::request::{FileScanRequest, OrderedScanHint, ScanHints, ZoneOrderHint};
pub use self::zones::{FileZone, FileZones, ZoneAnswerCache, ZoneAnswers, ZoneGrain};
use crate::io::ObjectId;
use crate::plan::{AggRequest, FieldId, IoCx, Plan};

/// A file format: opens files and plans scans of them.
pub trait FileFormat: Send + Sync + fmt::Debug + 'static {
    /// Short name, such as `"parquet"` or `"vortex"`.
    fn name(&self) -> &'static str;

    /// File extension without the dot, such as `"parquet"`.
    fn extension(&self) -> &'static str;

    /// Reads the metadata of the file registered as `object` on `io`'s scheduler: what
    /// [`FileMetadata::plan`] needs to start, leaving the rest for `plan` to read.
    fn open<'a>(
        &'a self,
        object: ObjectId,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<dyn FileMetadata>>>;

    /// Like [`Self::open`], also reading up front whatever `options` says the host will ask of
    /// the file.
    fn open_with<'a>(
        &'a self,
        object: ObjectId,
        options: FileOpenOptions,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<dyn FileMetadata>>> {
        let _ = options;
        self.open(object, io)
    }
}

/// What a host will ask of a file it opens, so the format can read the metadata that answers it
/// while it reads the footer.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FileOpenOptions {
    /// Columns the host asks [`FileMetadata::zone_aggregates`] of at [`ZoneGrain::Finest`],
    /// wanting the finest zones the file keeps (Parquet pages, say) rather than whatever the
    /// footer alone answers. Only these columns' zone metadata is read up front; planning still
    /// reads what each scan needs of the others.
    pub finest_zones: Vec<FieldId>,
    /// Read every column's finest zone metadata up front, however the format reads it cheapest
    /// (Parquet reads all page indexes in one range), so planning reads no metadata. A host
    /// that keeps opened files across queries asks for this; one that opens a file per query
    /// does not.
    pub all_finest_zones: bool,
}

impl FileOpenOptions {
    /// Asks for every column's finest zones, read up front.
    #[must_use]
    pub fn all_finest_zones() -> Self {
        Self {
            finest_zones: Vec::new(),
            all_finest_zones: true,
        }
    }
}

/// An opened file's metadata, cached across queries.
pub trait FileMetadata: Send + Sync + fmt::Debug + 'static {
    /// The file's rows, a struct.
    fn dtype(&self) -> &DType;

    /// The rows the file's plans address, before any deletes: the row space that row addresses,
    /// [`FileScanRequest::deletes`] and an unpruned plan's [`crate::plan::Plan::row_count`] all
    /// count in.
    ///
    /// A file that deletes some of its own rows (a DuckDB table's deleted tuples, say) counts
    /// them here too. Its live rows are what [`Self::summarize`] answers for a `count` request,
    /// and only when it knows them exactly; an engine that finds the two differ, or gets no
    /// answer, must treat the file as possibly holding deleted rows.
    fn row_count(&self) -> u64;

    /// Answers a whole-file aggregate (`min`, `max`, `null_count`, `count`, ...) over the file's
    /// live rows from metadata, or `None` when the metadata cannot answer it exactly.
    fn summarize(&self, request: &AggRequest) -> Option<Scalar>;

    /// Whether the file keeps a membership index (such as a bloom filter) on top-level column
    /// `column` that [`FileScanRequest::index_probes`] would attach.
    fn has_membership_index(&self, column: FieldId) -> bool {
        let _ = column;
        false
    }

    /// Answers `requests` zone by zone at `grain` as a zone table: one array per request, one
    /// row per zone, or `None` when the metadata cannot describe every zone.
    ///
    /// Consumers evaluate every zone at once, so formats with many zones should build each
    /// column straight from their stored statistics (no per-zone scalars) and memoize answers
    /// in a [`ZoneAnswerCache`].
    ///
    /// Every request must aggregate the same top-level column (see
    /// [`AggRequest::shared_top_field`]); the zones partition that column's rows, and a format
    /// may partition different columns differently.
    fn zone_aggregates(&self, requests: &[AggRequest], grain: ZoneGrain) -> Option<ZoneAnswers> {
        let _ = (requests, grain);
        None
    }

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
    /// Zones the request's static conjuncts pruned while planning, for scan telemetry.
    pub static_zones_pruned: u64,
    /// Zones the request's dynamic conjuncts pruned while planning, beyond what the static
    /// ones pruned, for scan telemetry.
    pub dynamic_zones_pruned: u64,
}

impl FilePlan {
    /// A plan that pruned nothing.
    #[must_use]
    pub const fn new(plan: Arc<Plan>) -> Self {
        Self {
            plan,
            static_zones_pruned: 0,
            dynamic_zones_pruned: 0,
        }
    }
}
