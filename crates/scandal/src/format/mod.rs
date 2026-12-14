//! A format describes physical layout and implements discovery and decoding.
//! A table adapter can assemble these nodes into a root [crate::Plan]. The
//! execution host supplies resources and drives the scan without knowing how
//! the root is stored. Core derives an [ExpansionRequest] for each subtree from the
//! engine's [crate::operator::scan::ScanRequest] and the current proofs and row restrictions.
//!
//! File-backed nodes use two operations.
//!
//! 1. **Open** ([`FileFormat::open`]), once per file and cacheable across queries: read the footer
//!    through the sans-IO [`IoCx`] and keep whatever metadata later questions need. How much a format reads up front
//!    is the format's own option (`ParquetFormat::with_eager_page_indexes`, say), for hosts that
//!    keep opened files across queries. The node keeps the file's [`ObjectSpec`] but no
//!    [`crate::io::ObjectId`], because object ids belong to one request's scheduler.
//! 2. **Expand** ([`LazyNode::expand`]), once per file per request: register the file on the
//!    request's scheduler and build its row-group/page plan for an [`ExpansionRequest`], pruning with the
//!    request's conjuncts and honouring its [`ScanRequirements`]. Expanding may read metadata open left
//!    behind (Parquet page indexes, say, including those [`ScanRequirements::finest_zones`] asks for).
//!
//! Every method answers from metadata already in memory except those that take a [`IoCx`]; the
//! sync ones run inside engine optimizer rules, which cannot wait for I/O.

mod directory;
mod file_plan;
mod index;
mod parts;
pub(crate) mod request;
mod snapshot;
mod zones;

use std::fmt;
use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};

pub use self::directory::{Directory, FileCatalog, FileMetadataSink, FileSchemaPolicy};
pub use self::file_plan::ExpandedFile;
pub use self::index::{IndexProbeCounters, IndexProbeSnapshot};
pub use self::parts::PlanPart;
pub use self::request::{
    ExpansionRequest, OrderedScanRequirement, ScanHints, ScanRequirements, ZonePruningCounters,
    ZoneRankingHint,
};
pub(crate) use self::request::{OpenSnapshot, SubtreeRequest};
pub use self::snapshot::DirectorySnapshot;
pub use self::zones::{FileZone, FileZones, ZoneAnswerCache, ZoneAnswers, ZoneGrain};
use crate::io::{ByteRead, FetchPriority, ObjectId, ObjectSpec, ReadTarget};
pub use crate::plan::demand::SubtreeDemand;
use crate::plan::{IoCx, LazyNode};

/// Opens a file as reusable physical metadata.
///
/// Both the format and the returned node can outlive the host that opened the file.
/// Keep the object description and immutable metadata here. Scheduler registrations,
/// host callbacks and request-specific pruning belong to the individual expansion.
pub trait FileFormat: Send + Sync + fmt::Debug + 'static {
    /// Diagnostic name only. Configured readers can share a name.
    fn name(&self) -> &'static str {
        std::any::type_name::<Self>()
    }

    /// Optional suffix suggestion without the dot. Hosts own path matching.
    fn extension(&self) -> &'static str {
        ""
    }

    /// If this reader can start from a supplied object suffix, choose its length.
    /// The host may discover the revision and size in that GET and pass the
    /// bytes to [`IoCx::take_opening_tail`] under the final binding. The reader
    /// must still support an ordinary open when no suffix is supplied.
    fn opening_tail_bytes(&self, _size: Option<u64>, _recommended: u32) -> Option<u32> {
        None
    }

    /// Read only the metadata needed to start [`LazyNode::expand`]. Use
    /// [`IoCx::bind_object`] before reading bytes. A reusable node retains the
    /// descriptor and binds it again at expansion on the current host.
    fn open<'a>(
        &'a self,
        object: &'a ObjectSpec,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<dyn LazyNode>>>;
}

impl IoCx<'_> {
    /// Issue the format’s first suffix against a discovery route. A host can
    /// use the response metadata to bind the verified revision before
    /// calling [`Self::set_opening_tail`] and [`FileFormat::open`].
    /// `None` asks the host to resolve the descriptor another way.
    pub async fn read_opening_tail(
        &mut self,
        id: ObjectId,
        format: &dyn FileFormat,
        size: Option<u64>,
    ) -> VortexResult<Option<ByteBuffer>> {
        let recommended = self.scheduler().recommended_footer_tail_bytes(id, size);
        let Some(mut len) = format.opening_tail_bytes(size, recommended) else {
            return Ok(None);
        };
        // A caller's length bounds the reservation even though the probe
        // must still establish the actual extent from the suffix response.
        if let Some(limit) = size.and_then(|size| u32::try_from(size).ok()) {
            len = len.min(limit);
        }
        let target = ReadTarget::new(id, ByteRead::suffix(len.max(1)));
        let handles = self
            .submit_fetch([target], FetchPriority::Pioneer)
            .wait()
            .await?;
        let bytes = handles
            .first()
            .and_then(|tail| tail.as_host_opt().cloned())
            .ok_or_else(|| vortex_err!("missing host buffer for opening suffix"))?;
        Ok(Some(bytes))
    }
}
