//! A format describes physical layout and implements discovery and decoding.
//! A table adapter can assemble these nodes into a root [crate::Plan]. The
//! execution host supplies resources and drives the scan without knowing how
//! the root is stored. Core derives an [ExpansionRequest] for each subtree from the
//! engine's [crate::operator::scan::ScanRequest] and the current proofs and row restrictions.
//!
//! File-backed nodes use two operations.
//!
//! 1. **Open** ([`FileFormat::open`]), once per file and cacheable across queries: read the footer
//!    through the sans-IO [`IoContext`]. Keep immutable facts and describe any optional inputs.
//!    Retaining the node does not request those inputs. The node keeps the file's [`ObjectSpec`] but no
//!    [`crate::io::ObjectId`], because object ids belong to one request's scheduler.
//! 2. **Expand** ([`LazyNode::expand`]), once per file per request: register the file on the
//!    request's scheduler and build its row-group/page plan for an [`ExpansionRequest`], pruning with the
//!    request's conjuncts and honouring its [`ScanRequirements`]. Expanding may read metadata open left
//!    behind (Parquet page indexes, say).
//!
//! Every method answers from metadata already in memory except those that take a [`IoContext`]; the
//! sync ones run inside engine optimizer rules, which cannot wait for I/O.
//!
//! ## Fetch-decode dependencies
//!
//! A [`FetchDecode`] lists the required targets for one decode. Scandal
//! submits them together and supplies the buffers in declaration order.
//! A decoder can also inspect [`ResidentBytes`] for optional inputs that
//! arrived with the transfer. Missing optional bytes create no demand.
//!
//! When decoding reveals another dependency, [`IoContext::discover`]
//! drives the continuation. A parser returns [`std::ops::ControlFlow::Continue`]
//! with the next batch or [`std::ops::ControlFlow::Break`] with the result.
//! A [`RetainedTail`] lets a decoder reuse partial opening transfers.

mod directory;
mod fetch;
mod file_plan;
mod footer;
mod index;
mod parts;
pub(crate) mod request;
mod snapshot;
mod zones;

use std::fmt;
use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_error::VortexResult;

pub(crate) use self::directory::UnopenedFile;
pub use self::directory::{Directory, FileCatalog, FileSchemaPolicy};
pub use self::fetch::{FetchDecode, ResidentBytes, RetainedTail};
pub use self::file_plan::ExpandedFile;
pub use self::footer::FooterLayout;
pub use self::index::{IndexProbeCounters, IndexProbeSnapshot};
pub use self::parts::PlanPart;
pub use self::request::{
    ExpansionRequest, OrderedScanRequirement, ScanHints, ScanRequirements, ZonePruningCounters,
    ZoneRankingHint,
};
pub(crate) use self::request::{OpenSnapshot, SubtreeRequest};
pub use self::snapshot::DirectorySnapshot;
pub use self::zones::ZoneAnswers;
use crate::io::ObjectSpec;
pub use crate::plan::demand::SubtreeDemand;
use crate::plan::{ExpansionScope, IoContext, LazyNode};
pub use crate::scan::planner::opening::{OpeningEvidence, PrunedWindows, ZoneDemand, ZoneInputs};
pub use crate::scan::planner::resident::ResidentSelection;
use vortex_array::dtype::DType;
use vortex_error::vortex_ensure;

/// Validated physical-metadata node produced by [`FileFormat::open`].
///
/// Guarantees at construction that the wrapped [`LazyNode`] is self-contained
/// (`ExpansionScope::Independent` and not itself an unopened metadata descriptor),
/// making the `ObjectSpec -> OpenedFile -> Plan` lifecycle explicit.
#[derive(Clone, Debug)]
pub struct OpenedFile {
    node: Arc<dyn LazyNode>,
}

impl OpenedFile {
    fn validate(node: &Arc<dyn LazyNode>) -> VortexResult<()> {
        vortex_ensure!(
            node.expansion_scope() == ExpansionScope::Independent
                && node.metadata_source().is_none(),
            "opened file metadata must be self-contained (ExpansionScope::Independent)"
        );
        Ok(())
    }

    /// Wrap validated, host-independent reusable physical metadata.
    ///
    /// Fails if `node` is not self-contained or does not declare
    /// [`LazyNode::is_reusable_metadata`] as `true`.
    pub fn reusable(node: Arc<dyn LazyNode>) -> VortexResult<Self> {
        Self::validate(&node)?;
        vortex_ensure!(
            node.is_reusable_metadata(),
            "reusable OpenedFile requires LazyNode::is_reusable_metadata() == true"
        );
        Ok(Self { node })
    }

    /// Wrap validated physical metadata that may be scoped to the current
    /// execution (not necessarily restartable across independent hosts).
    pub fn scoped(node: Arc<dyn LazyNode>) -> VortexResult<Self> {
        Self::validate(&node)?;
        Ok(Self { node })
    }

    /// Whether the wrapped metadata can be shared across independent scans and
    /// entered into a [`DirectorySnapshot`].
    #[must_use]
    pub fn is_reusable(&self) -> bool {
        self.node.is_reusable_metadata()
    }

    /// The opened file's physical schema.
    #[must_use]
    pub fn dtype(&self) -> &DType {
        self.node.dtype()
    }

    /// The opened file's physical row domain before deletes.
    #[must_use]
    pub fn row_domain(&self) -> crate::RowDomain {
        self.node.row_domain()
    }

    /// Borrow the underlying [`LazyNode`].
    #[must_use]
    pub const fn node(&self) -> &Arc<dyn LazyNode> {
        &self.node
    }

    /// Unwrap the underlying [`LazyNode`].
    #[must_use]
    pub fn into_node(self) -> Arc<dyn LazyNode> {
        self.node
    }
}

impl From<OpenedFile> for Arc<dyn LazyNode> {
    fn from(file: OpenedFile) -> Self {
        file.into_node()
    }
}

/// Opens a file as physical metadata ([`OpenedFile`]).
///
/// Both the format and a reusable returned node can outlive the host that opened the file.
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

    /// Describe a footer that can be opened from a supplied object suffix.
    /// Readers use [`IoContext::read_footer_tail`] under the final binding, whether
    /// or not a host discovered the revision and size with a suffix probe.
    fn footer_layout(&self) -> Option<FooterLayout> {
        None
    }

    /// Whether this format instance is free of execution-scoped state and safe
    /// to retain inside a restartable [`DirectorySnapshot`].
    fn is_reusable(&self) -> bool {
        true
    }

    /// Whether the primary object's bytes, path and bind arguments completely
    /// determine all reusable metadata opened by [`Self::open`], allowing hosts
    /// to cache and reuse parsed footers keyed on the primary object validator.
    /// Formats with mutable sidecars should leave this `false`.
    fn supports_primary_object_footer_reuse(&self) -> bool {
        false
    }

    /// Read only the metadata needed to start [`LazyNode::expand`]. Use
    /// [`IoContext::bind_object`] before reading bytes. A reusable node retains the
    /// descriptor and binds it again at expansion on the current host.
    fn open<'a>(
        &'a self,
        object: &'a ObjectSpec,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<OpenedFile>>;
}
