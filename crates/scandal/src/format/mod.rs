//! The declarative file-format API: how a file becomes a plan node.
//!
//! A format crate (`scandal-parquet`, `scandal-vortex`, ...) implements [`FileFormat`], whose
//! [`FileFormat::open`] reads a file's footer into a [`LazyNode`]: the opened file, a node of the
//! table's plan. A host engine (`scandal-datafusion`, `scandal-duckdb`) holds one plan per table
//! and only ever talks to it: optimizer rules ask the plan plan-time questions
//! ([`crate::plan::Plan::zone_aggregates`], [`crate::plan::Plan::summarize`]) and express what
//! they decided as a [`ScanRequest`], which each node turns into its part of the plan when the
//! scan expands it.
//!
//! The lifecycle has two phases:
//!
//! 1. **Open** ([`FileFormat::open`]), once per file and cacheable across queries: read the footer
//!    through the sans-IO [`IoCx`] and keep whatever metadata later questions need, plus what
//!    [`FileOpenOptions`] asks for. The node keeps the file's [`ObjectSpec`] but no
//!    [`crate::io::ObjectId`], because object ids belong to one query's scheduler.
//! 2. **Expand** ([`LazyNode::expand`]), once per file per query: register the file on the
//!    query's scheduler and build its row-group/page plan for a [`ScanRequest`], pruning with the
//!    request's conjuncts and honouring its [`ScanHints`]. Expanding may read metadata open left
//!    behind (Parquet page indexes, say, including those [`ScanHints::finest_zones`] asks for).
//!
//! Every method answers from metadata already in memory except those that take an [`IoCx`]; the
//! sync ones run inside engine optimizer rules, which cannot wait for I/O.

mod directory;
mod file_plan;
mod index;
mod parts;
mod request;
mod zones;

use std::fmt;
use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_error::VortexResult;

pub use self::directory::{Directory, KeepOpened};
pub use self::file_plan::FilePlan;
pub use self::index::{IndexProbeCounters, IndexProbeCounts};
pub use self::parts::PlanPart;
pub(crate) use self::parts::expand_whole;
pub use self::request::{OrderedScanHint, PrunedZones, ScanHints, ScanRequest, ZoneOrderHint};
pub use self::zones::{FileZone, FileZones, ZoneAnswerCache, ZoneAnswers, ZoneGrain};
use crate::io::ObjectSpec;
use crate::plan::{IoCx, LazyNode};

/// A file format: opens files as plan nodes.
pub trait FileFormat: Send + Sync + fmt::Debug + 'static {
    /// Short name, such as `"parquet"` or `"vortex"`.
    fn name(&self) -> &'static str;

    /// File extension without the dot, such as `"parquet"`.
    fn extension(&self) -> &'static str;

    /// Reads the metadata of the file `object`, registering it on `io`'s scheduler, as the
    /// file's node: what [`LazyNode::expand`] needs to start, leaving the rest for it to read.
    fn open<'a>(
        &'a self,
        object: &'a ObjectSpec,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<dyn LazyNode>>>;

    /// Like [`Self::open`], also reading up front whatever `options` says the host will ask of
    /// the file.
    fn open_with<'a>(
        &'a self,
        object: &'a ObjectSpec,
        options: FileOpenOptions,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<dyn LazyNode>>> {
        let _ = options;
        self.open(object, io)
    }
}

/// What a host will ask of every scan of a file it opens and keeps, so the format can read the
/// metadata that answers it while it reads the footer.
///
/// What one scan asks goes in its [`ScanRequest`] instead: a node that is already built
/// cannot take open-time options, so a scan that wants finest zones on a few columns asks
/// through [`ScanHints::finest_zones`], and the file reads them while planning.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FileOpenOptions {
    /// Read every column's finest zone metadata up front, however the format reads it cheapest
    /// (Parquet reads all page indexes in one range), so planning reads no metadata. A host
    /// that keeps opened files across queries asks for this; one that opens a file per query
    /// does not.
    pub all_finest_zones: bool,
}

impl FileOpenOptions {
    /// Asks for every column's finest zones, read up front.
    #[must_use]
    pub const fn all_finest_zones() -> Self {
        Self {
            all_finest_zones: true,
        }
    }
}
