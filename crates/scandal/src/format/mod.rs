//! A format describes physical layout and implements discovery and decoding.
//! A table adapter can assemble these nodes into a root [crate::Plan]. The
//! execution host supplies resources and drives the scan without knowing how
//! the root is stored. Core derives an [ExpansionRequest] for each subtree from the
//! engine's [crate::operator::scan::ScanRequest] and the current proofs and row restrictions.
//!
//! File-backed nodes use two operations.
//!
//! 1. **Open** ([`FileFormat::open`]), once per file and cacheable across queries: read the footer
//!    through the sans-IO [`NodeIo`] and keep whatever metadata later questions need. How much a format reads up front
//!    is the format's own option (`ParquetFormat::with_eager_page_indexes`, say), for hosts that
//!    keep opened files across queries. The node keeps the file's [`ObjectSpec`] but no
//!    [`crate::io::ObjectId`], because object ids belong to one query's scheduler.
//! 2. **Expand** ([`LazyNode::expand`]), once per file per query: register the file on the
//!    query's scheduler and build its row-group/page plan for an [`ExpansionRequest`], pruning with the
//!    request's conjuncts and honouring its [`LayoutRequirements`]. Expanding may read metadata open left
//!    behind (Parquet page indexes, say, including those [`LayoutRequirements::finest_zones`] asks for).
//!
//! Every method answers from metadata already in memory except those that take a [`NodeIo`]; the
//! sync ones run inside engine optimizer rules, which cannot wait for I/O.

mod directory;
mod file_plan;
mod index;
mod layout;
mod parts;
pub(crate) mod request;
mod zones;

use std::fmt;
use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_error::VortexResult;

pub use self::directory::{Directory, FileCatalog, FileMetadataSink, FileSchemaPolicy};
pub use self::file_plan::{ExpandedFile, FileZoneMetadata, FileZoneSource};
pub use self::index::{IndexProbeCounters, IndexProbeSnapshot};
pub use self::layout::Layout;
pub use self::parts::PlanPart;
pub(crate) use self::parts::expand_whole;
pub use self::request::{
    ExpansionRequest, LayoutHints, LayoutRequirements, OrderedScanRequirement, ZonePruningCounters,
    ZoneRankingHint,
};
pub(crate) use self::request::{OpenSnapshot, SubtreeRequest};
pub use self::zones::{FileZone, FileZones, ZoneAnswerCache, ZoneAnswers, ZoneGrain};
use crate::io::ObjectSpec;
pub use crate::plan::demand::LayoutDemand;
use crate::plan::{LazyNode, NodeIo};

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
    /// [`NodeIo::bind_object`] before reading bytes. A reusable node retains the
    /// descriptor and binds it again at expansion on the current host.
    fn open<'a>(
        &'a self,
        object: &'a ObjectSpec,
        io: &'a mut NodeIo<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<dyn LazyNode>>>;
}
