//! The declarative file-format API: how a file becomes a [`ScanSource`].
//!
//! A format crate (`scandal-parquet`, `scandal-vortex`, ...) implements [`FileFormat`], whose
//! [`FileFormat::open`] reads a file's footer into a [`ScanSource`]; a host engine
//! (`scandal-datafusion`, `scandal-duckdb`) only ever talks to these traits. Engine-specific
//! optimizer rules never inspect a footer: they ask the [`ScanSource`] plan-time questions and
//! express what they decided as a [`FileScanRequest`], which the source turns into a
//! [`crate::plan::Plan`].
//!
//! The lifecycle has two phases:
//!
//! 1. **Open** ([`FileFormat::open`]), once per file and cacheable across queries: read the footer
//!    through the sans-IO [`IoCx`] and keep whatever metadata later questions need, plus what
//!    [`FileOpenOptions`] asks for. The result keeps the file's [`ObjectSpec`] but no
//!    [`crate::io::ObjectId`], because object ids belong to one query's scheduler.
//! 2. **Plan** ([`ScanSource::plan`]), once per file per query: register the file on the query's
//!    scheduler and build its [`crate::plan::Plan`] for a [`FileScanRequest`], pruning with the
//!    request's conjuncts and honouring its [`ScanHints`]. Planning may read metadata open left
//!    behind (Parquet page indexes, say, including those [`ScanHints::finest_zones`] asks for),
//!    but never keeps it: what the sync methods answer depends only on how the file was opened.
//!
//! Every method answers from metadata already in memory except those that take an [`IoCx`]; the
//! sync ones run inside engine optimizer rules, which cannot wait for I/O.

mod index;
mod request;
mod zones;

use std::fmt;
use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_error::VortexResult;

pub use self::index::{IndexProbeCounters, IndexProbeCounts};
pub use self::request::{FileScanRequest, OrderedScanHint, ScanHints, ZoneOrderHint};
pub use self::zones::{FileZone, FileZones, ZoneAnswerCache, ZoneAnswers, ZoneGrain};
use crate::io::ObjectSpec;
use crate::plan::IoCx;
use crate::source::ScanSource;

/// A file format: opens files as [`ScanSource`]s.
pub trait FileFormat: Send + Sync + fmt::Debug + 'static {
    /// Short name, such as `"parquet"` or `"vortex"`.
    fn name(&self) -> &'static str;

    /// File extension without the dot, such as `"parquet"`.
    fn extension(&self) -> &'static str;

    /// Reads the metadata of the file `object`, registering it on `io`'s scheduler: what
    /// [`ScanSource::plan`] needs to start, leaving the rest for `plan` to read.
    fn open<'a>(
        &'a self,
        object: &'a ObjectSpec,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<dyn ScanSource>>>;

    /// Like [`Self::open`], also reading up front whatever `options` says the host will ask of
    /// the file.
    fn open_with<'a>(
        &'a self,
        object: &'a ObjectSpec,
        options: FileOpenOptions,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<dyn ScanSource>>> {
        let _ = options;
        self.open(object, io)
    }
}

/// What a host will ask of every scan of a file it opens and keeps, so the format can read the
/// metadata that answers it while it reads the footer.
///
/// What one scan asks goes in its [`FileScanRequest`] instead: a source that is already built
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
