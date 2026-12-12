//! The declarative file-format API: how a file becomes a plan node.
//!
//! A format crate (`scandal-parquet`, `scandal-vortex`, ...) implements [`FileFormat`], whose
//! [`FileFormat::open`] reads a file's footer into a [`LazyNode`]: the opened file, a node of the
//! table's reusable [`Layout`]. Host optimizer rules ask its root metadata questions
//! ([`crate::plan::Plan::zone_aggregates`], [`crate::plan::Plan::summarize`]) and express what
//! they decided as a [`ScanRequest`], which each node turns into its part of the plan when the
//! scan expands it.
//!
//! The lifecycle has two phases:
//!
//! 1. **Open** ([`FileFormat::open`]), once per file and cacheable across queries: read the footer
//!    through the sans-IO [`IoCx`] and keep whatever metadata later questions need. How much a format reads up front
//!    is the format's own option (`ParquetFormat::with_eager_page_indexes`, say), for hosts that
//!    keep opened files across queries. The node keeps the file's [`ObjectSpec`] but no
//!    [`crate::io::ObjectId`], because object ids belong to one query's scheduler.
//! 2. **Expand** ([`LazyNode::expand`]), once per file per query: register the file on the
//!    query's scheduler and build its row-group/page plan for a [`ScanRequest`], pruning with the
//!    request's conjuncts and honouring its [`ScanNeeds`]. Expanding may read metadata open left
//!    behind (Parquet page indexes, say, including those [`ScanNeeds::finest_zones`] asks for).
//!
//! Every method answers from metadata already in memory except those that take an [`IoCx`]; the
//! sync ones run inside engine optimizer rules, which cannot wait for I/O.

mod directory;
mod file_plan;
mod index;
mod layout;
mod parts;
mod request;
mod zones;

use std::fmt;
use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_error::VortexResult;

pub use self::directory::{Directory, FileCatalog, FileSchema, KeepOpened};
pub use self::file_plan::FilePlan;
pub use self::index::{IndexProbeCounters, IndexProbeCounts};
pub use self::layout::Layout;
pub use self::parts::PlanPart;
pub(crate) use self::parts::expand_whole;
pub(crate) use self::request::{Expansion, Region};
pub use self::request::{
    OrderedScanHint, PrunedZones, ScanNeeds, ScanRequest, ScanSpec, ScanTuning, ZoneOrderHint,
};
pub use self::zones::{FileZone, FileZones, ZoneAnswerCache, ZoneAnswers, ZoneGrain};
use crate::io::ObjectSpec;
use crate::plan::{IoCx, LazyNode};

/// Opens a file as reusable physical metadata.
///
/// Both the format and the returned node can outlive the host that opened the file.
/// Keep the object description and immutable metadata here. Scheduler registrations,
/// host callbacks and query-specific pruning belong to the individual expansion.
pub trait FileFormat: Send + Sync + fmt::Debug + 'static {
    /// Short name, such as `"parquet"` or `"vortex"`.
    fn name(&self) -> &'static str;

    /// File extension without the dot, such as `"parquet"`.
    fn extension(&self) -> &'static str;

    /// Read only the metadata needed to start [`LazyNode::expand`]. Use
    /// [`IoCx::bind_object`] before reading bytes. A reusable node retains the
    /// descriptor and binds it again at expansion on the current host.
    fn open<'a>(
        &'a self,
        object: &'a ObjectSpec,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<dyn LazyNode>>>;
}
