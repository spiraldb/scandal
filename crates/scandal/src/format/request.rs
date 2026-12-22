//! [`ExpansionRequest`]: scoped inputs for asynchronous format expansion.

mod dictionary;
pub use dictionary::{DictionaryLayout, DictionaryPolicy, dict_pushdown_cols};
mod expansion;
mod file;
mod host;
pub(crate) use expansion::{OpenSnapshot, SubtreeRequest};
mod predicates;
mod reduction;
use predicates::OpenPredicates;

#[cfg(test)]
mod tests;

use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use std::any::{Any, TypeId};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use vortex_session::VortexSession;

use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail};

use super::IndexProbeCounters;
use crate::compile::program::{PartialMergeStrategy, ResidualConjuncts};
use crate::compile::{CompiledConjunct, ScanProgram};
use crate::format::SubtreeDemand;
use crate::kernel::ObjectLatencyProfile;
use crate::kernel::morsel::{PageMorsels, PageTarget};
use crate::plan::{AggRequest, DeleteSource, FieldOrdinal, IoContext, LazyNode};

pub use host::ScanRequest;

#[derive(Default)]
struct ScanExtensions(Mutex<FxHashMap<TypeId, Arc<dyn Any + Send + Sync>>>);

impl fmt::Debug for ScanExtensions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScanExtensions")
            .field("len", &self.0.lock().len())
            .finish()
    }
}

/// A snapshot for format expansion. A child can carry proofs and physical
/// ordinals that hold only inside that subtree. It cannot start a scan.
///
/// ```compile_fail,E0308
/// use scandal::format::{DirectorySnapshot, ExpansionRequest};
/// use scandal::operator::scan::ScanOrder;
/// fn restart(snapshot: &DirectorySnapshot, expansion: ExpansionRequest) {
///     let _ = snapshot.prepare(expansion, ScanOrder::Unordered);
/// }
/// ```
#[derive(Clone, Debug)]
pub struct ExpansionRequest {
    request: ScanRequest,
    // A projected file must expose fields for the table-schema remap.
    require_exact_schema: bool,
    session: VortexSession,
    demand: Option<Arc<SubtreeDemand>>,
    /// Execution-local refinement of the compiled partial merge orders, indexed by
    /// output measure. No allocation when the physical input adds no proof.
    pub(crate) bound_merge_strategies: Option<Arc<[PartialMergeStrategy]>>,
    open: Option<Arc<OpenPredicates>>,
    pub(crate) file_metadata_sink: Option<Arc<dyn super::FileMetadataSink>>,
    /// Where membership indexes credit probes for this execution.
    pub(crate) index_probes: Option<Arc<IndexProbeCounters>>,
    pub(crate) evidence_policy: crate::scan::EvidencePolicy,
    /// Where nodes count zones pruned while expanding.
    pub(crate) pruned: Option<Arc<ZonePruningCounters>>,
    /// Strictly scan-scoped typed extension cache shared across all files of one scan.
    extensions: Arc<ScanExtensions>,
}

impl ExpansionRequest {
    /// Returns a scan-scoped extension value of type `T` shared across all files
    /// and subtrees expanded under this request, and dropped when the scan ends.
    #[must_use]
    pub fn scan_extension<T: Default + Send + Sync + 'static>(&self) -> Arc<T> {
        let mut map = self.extensions.0.lock();
        let id = TypeId::of::<T>();
        if let Some(existing) = map.get(&id)
            && let Ok(typed) = Arc::clone(existing).downcast::<T>()
        {
            return typed;
        }
        let value = Arc::new(T::default());
        map.insert(id, Arc::clone(&value) as Arc<dyn Any + Send + Sync>);
        value
    }

    /// The compiled request. For scoped inputs and proofs use [Self::demand_for].
    #[must_use]
    pub(crate) fn program(&self) -> &Arc<ScanProgram> {
        &self.request.program
    }

    /// Whether the original output is a scalar aggregate. A grouped reduction
    /// or a narrowed projection cannot establish this from local demand.
    #[must_use]
    pub fn is_scalar_aggregate(&self) -> bool {
        self.request.program.is_scalar_aggregate()
    }

    /// Accounting shared with deferred probes created by this expansion.
    #[must_use]
    pub fn index_probes(&self) -> Option<&Arc<IndexProbeCounters>> {
        self.index_probes.as_ref()
    }

    /// Requirements in this subtree's physical coordinates.
    #[must_use]
    pub fn requirements(&self) -> &ScanRequirements {
        &self.request.requirements
    }

    /// Scan preferences for this expansion.
    #[must_use]
    pub fn hints(&self) -> &ScanHints {
        &self.request.hints
    }

    /// File-relative deletes still owned by this subtree.
    #[must_use]
    pub fn deletes(&self) -> Option<&Arc<dyn DeleteSource>> {
        self.request.deletes.as_ref()
    }

    /// Session used for predicate binding and evaluation in this execution.
    #[must_use]
    pub fn session(&self) -> &VortexSession {
        &self.session
    }

    pub(crate) fn clear_zone_order(&mut self) {
        self.request.hints.zone_order = None;
    }

    /// Retain a partition source when a later generation, order, aggregate
    /// or positional constraint can still make use of its statistics.
    #[must_use]
    pub fn needs_runtime_zones(&self) -> bool {
        !self.requirements().dynamic_zone_cols.is_empty()
            || self.has_open_dynamic_conjuncts()
            || self.requirements().ordered.is_some()
            || !self.allows_open_pruning()
            // A count of selected rows consumes the selection itself. A
            // column aggregate can additionally use per-zone partials.
            || (self.is_scalar_aggregate()
                && self.program().aggregates().iter().any(|r| !r.is_row_count()))
    }

    /// Optional evidence can be declined independently of mandatory ordered cuts.
    #[must_use]
    pub fn may_read_page_indexes(&self) -> bool {
        self.evidence_policy != crate::scan::EvidencePolicy::SkipOptionalEvidence
    }

    /// Resolve the page sizing policy once for both index discovery and cutting.
    /// Fine ordered scans use their key's exact pages when available.
    #[must_use]
    pub fn page_morsels(
        &self,
        node: &dyn LazyNode,
        groups: usize,
        profile: Option<ObjectLatencyProfile>,
    ) -> PageMorsels {
        let hints = self.hints();
        let target = if let Some(order) = self.requirements().ordered {
            if order.fine_zones {
                PageTarget::Adaptive
            } else {
                PageTarget::Whole
            }
        } else if hints.random_access || (self.ranks_dynamic_zones() && groups <= 1) {
            PageTarget::Values(1)
        } else if self.can_answer_from_metadata(node) {
            PageTarget::Whole
        } else if let Some(rows) = hints.target_morsel_rows {
            PageTarget::Values(rows)
        } else if profile.is_some_and(|p| p.is_high_latency()) {
            PageTarget::Whole
        } else {
            PageTarget::Adaptive
        };
        PageMorsels {
            workers: hints.expected_workers.max(1),
            target,
        }
    }

    /// A rank key warrants keeping zones independently addressable when
    /// the consumer can tighten a predicate on that same column.
    #[must_use]
    pub fn ranks_dynamic_zones(&self) -> bool {
        self.request.hints.zone_order.is_some_and(|key| {
            self.request
                .requirements
                .dynamic_zone_cols
                .contains(&key.column)
        })
    }

    /// Ranking hints must be available before the first partition is
    /// scheduled. Only a live Top-K bound can benefit from paying for them.
    #[must_use]
    pub fn ranking_column(&self) -> Option<FieldOrdinal> {
        self.hints()
            .zone_order
            .filter(|_| {
                self.requirements().ordered.is_none()
                    && self.ranks_dynamic_zones()
                    && self.evidence_policy != crate::scan::EvidencePolicy::SkipOptionalEvidence
            })
            .map(|hint| hint.column)
    }

    /// Whether every physical field must retain its declared type, even
    /// when it will not be read. Schema remapping needs the complete schema.
    #[must_use]
    pub fn requires_exact_schema(&self) -> bool {
        self.require_exact_schema
    }

    /// Whether the consumer needs to inspect fields before worker execution.
    #[must_use]
    pub fn requires_field_sources(&self) -> bool {
        self.require_exact_schema
            || self.request.hints.random_access
            || self.request.requirements.ordered.is_some()
    }

    /// Predicates for opening this subtree, derived solely from the compiled request.
    #[must_use]
    pub fn open_conjuncts(&self) -> &[CompiledConjunct] {
        self.open
            .as_ref()
            .map_or(&self.request.program.conjuncts, |open| &open.all)
    }

    /// Static predicates in this subtree for attributing zone pruning.
    pub fn static_conjuncts(&self) -> impl Iterator<Item = &CompiledConjunct> {
        self.open_conjuncts()
            .iter()
            .enumerate()
            .filter_map(|(idx, predicate)| {
                self.dynamic_slots()
                    .binary_search(&idx)
                    .is_err()
                    .then_some(predicate)
            })
    }

    pub(crate) fn dynamic_slots(&self) -> &[usize] {
        self.open.as_ref().map_or(&[], |open| &open.dynamic)
    }

    /// Whether this subtree includes predicates derived from live inputs.
    #[must_use]
    pub fn has_open_dynamic_conjuncts(&self) -> bool {
        !self.dynamic_slots().is_empty()
    }

    /// Physical cuts used downstream must survive file expansion, even when
    /// no row address is projected.
    #[must_use]
    pub fn requires_positions(&self) -> bool {
        self.requirements().requires_positions()
    }

    /// May the format discard whole zones before building the plan? File-relative
    /// deletes can be sliced onto surviving zones. An enclosing selection or row
    /// address consumer needs the complete coordinate space.
    #[must_use]
    pub fn allows_open_pruning(&self) -> bool {
        !self.requires_positions()
            && self
                .demand
                .as_deref()
                .is_none_or(SubtreeDemand::compaction_allowed)
    }

    /// Resolve the subtree demand, preserving any enclosing row restrictions.
    /// Even when whole zones can be skipped, rows inside a surviving zone must
    /// stay aligned with the file's deletion vector.
    #[must_use]
    pub fn demand_for(&self, dtype: &DType) -> Arc<SubtreeDemand> {
        let mut demand = self
            .demand
            .clone()
            .unwrap_or_else(|| Arc::new(self.root_demand(dtype)));
        if self.request.deletes.is_some()
            && (!demand.has_opaque_filters() || demand.compaction_allowed())
        {
            demand = Arc::new(Arc::unwrap_or_clone(demand).with_row_restriction());
        } else if self.requires_positions() && demand.compaction_allowed() {
            demand = Arc::new(Arc::unwrap_or_clone(demand).preserve_positions());
        }
        demand
    }

    fn root_demand(&self, dtype: &DType) -> SubtreeDemand {
        let demand = SubtreeDemand::from_snapshots(
            &self.request.program,
            self.request.table_dtype.as_ref().unwrap_or(dtype),
            self.open_conjuncts(),
            self.open.as_ref().and_then(|open| open.elements.clone()),
        );
        if self.requires_positions() {
            demand.preserve_positions()
        } else {
            demand
        }
    }

    /// Use after a format has incorporated this file's deletes into its physical plan.
    /// Reapplying the mask to a compacted child would use the wrong coordinates.
    #[must_use]
    pub(crate) fn after_file_expansion(mut self) -> Self {
        self.request.deletes = None;
        self
    }

    /// Whether the scan answers this request of `node` from its metadata alone: an aggregate
    /// over every row, each of whose aggregates the node knows exactly. A node expanding a child
    /// it just opened leaves such a child lazy, so the scan can use its summary without reading payloads.
    #[must_use]
    pub fn can_answer_from_metadata(&self, node: &dyn LazyNode) -> bool {
        self.summary_requests(
            self.request.program.residuals(&[]),
            self.request.deletes.is_some(),
        )
        .is_some_and(|requests| {
            (0..requests.len()).all(|slot| self.summary_partial(slot, node).is_some())
        })
    }

    /// A whole-node summary only proves output for an unrestricted aggregate.
    /// Workers can supply ancestor proofs and know whether deletes still apply here.
    pub(crate) fn summary_requests(
        &self,
        residuals: ResidualConjuncts<'_>,
        pending_deletes: bool,
    ) -> Option<&[AggRequest]> {
        if !self.request.program.is_scalar_aggregate()
            || pending_deletes
            || residuals.any_remaining()
            || self
                .demand
                .as_deref()
                .is_some_and(|demand| demand.has_opaque_filters())
        {
            return None;
        }
        Some(self.request.program.aggregates())
    }

    /// Counts the zones nodes prune while expanding in `pruned`.
    #[must_use]
    pub fn with_pruned(mut self, pruned: Arc<ZonePruningCounters>) -> Self {
        self.pruned = Some(pruned);
        self
    }

    /// Credits `static_zones` pruned by static conjuncts and `dynamic_zones` pruned beyond them
    /// by dynamic ones to this execution.
    pub fn record_pruned(&self, static_zones: u64, dynamic_zones: u64) {
        if let Some(pruned) = &self.pruned {
            pruned.record(static_zones, dynamic_zones);
        }
    }

    /// Count probes made by this execution. This does not request index acquisition.
    #[must_use]
    pub fn with_index_probes(mut self, counters: Arc<IndexProbeCounters>) -> Self {
        self.index_probes = Some(counters);
        self
    }

    /// Bind a table's delete source before expanding the underlying file. Synchronous
    /// consumers need the full mask before even deferred chunks take their slices.
    pub async fn bind_file_deletes(
        &self,
        deletes: Arc<dyn DeleteSource>,
        row_count: u64,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Self> {
        if self.request.deletes.is_some() {
            vortex_bail!(
                "combine external and table file deletes in the same physical domain before expansion"
            );
        }
        let deletes = if self.request.requirements.preload_deletes {
            deletes.preload(row_count, io).await?
        } else {
            deletes
        };
        let mut child = self.clone();
        child.request.deletes = Some(deletes);
        Ok(child)
    }
}

/// Zones nodes pruned while expanding, before the scan saw them.
#[derive(Debug, Default)]
pub struct ZonePruningCounters {
    static_zones: AtomicU64,
    dynamic_zones: AtomicU64,
}

impl ZonePruningCounters {
    /// Credits `static_zones` and `dynamic_zones` pruned zones.
    pub fn record(&self, static_zones: u64, dynamic_zones: u64) {
        self.static_zones.fetch_add(static_zones, Ordering::Relaxed);
        self.dynamic_zones
            .fetch_add(dynamic_zones, Ordering::Relaxed);
    }

    /// Zones static conjuncts pruned so far.
    #[must_use]
    pub fn static_zones(&self) -> u64 {
        self.static_zones.load(Ordering::Acquire)
    }

    /// Zones dynamic conjuncts pruned so far, beyond what static ones pruned.
    #[must_use]
    pub fn dynamic_zones(&self) -> u64 {
        self.dynamic_zones.load(Ordering::Acquire)
    }
}

/// What the engine needs of a plan beyond the rows its request selects: an order, zone
/// evidence it will ask for, row addresses.
///
/// The contract: a format honours every need, is trivially satisfied by its snapshot (a file of a
/// single zone is ordered on any column), or fails the plan. Ignoring a need can return wrong
/// rows (an unordered merge, addresses that skip pruned rows) or leave the engine without the
/// evidence it plans its next step from.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ScanRequirements {
    /// The engine reads rows in this order, so zones must come out in it.
    pub ordered: Option<OrderedScanRequirement>,
    /// Emit each row's address in the file; implies no open-time pruning, because addresses must
    /// cover the whole file.
    pub row_address: bool,
    /// The consumer applies deletes synchronously. Resolve file deletes before
    /// chunking, including for partitions that will be materialized on demand.
    pub preload_deletes: bool,
    /// Columns whose dynamic filters (join keys, top-k thresholds) tighten during the scan; the
    /// plan must keep per-zone evidence for them even when the open-time conjuncts need none.
    pub dynamic_zone_cols: Vec<FieldOrdinal>,
}

impl ScanRequirements {
    /// Zone verification needs the original physical cuts even when the
    /// consumer does not request row addresses in the output.
    #[must_use]
    pub fn requires_positions(&self) -> bool {
        self.row_address || self.ordered.is_some_and(|order| order.verify_within_zones)
    }
}

/// How the engine would like a plan laid out: morsel sizes, encodings, access pattern.
///
/// The contract: a format may honour any of these or ignore them all. Each changes only how the
/// plan is cut and encoded, never which rows or values it returns, so a format that ignores one
/// is slower at worst.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ScanHints {
    /// Advisory preference for visiting promising subtrees first. This alone
    /// never requires finer partitioning or reading a zone map.
    pub zone_order: Option<ZoneRankingHint>,
    /// Workers available when Scandal sizes the scan.
    pub expected_workers: usize,
    /// Preferred rows per morsel when the physical runs can be divided.
    pub target_morsel_rows: Option<u64>,
    /// The engine reads the plan by row address, a few rows at a time, rather than scanning it:
    /// the format should keep the finest units it can address (Parquet pages) separate.
    pub random_access: bool,
    /// Extra columns to keep dictionary-encoded where the file is (a group-by key, say), so the
    /// engine can work on codes; it decodes whatever it gets.
    pub dict_cols: Vec<FieldOrdinal>,
}

/// An ordered scan: zones come out sorted on `column`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct OrderedScanRequirement {
    /// The leading sort column.
    pub column: FieldOrdinal,
    /// Descending rather than ascending.
    pub descending: bool,
    /// Rows within a zone are not known to be sorted, so the engine checks each zone.
    pub verify_within_zones: bool,
    /// The order was proven on the format's finest zones (Parquet pages rather than row groups,
    /// the zones of a Vortex column's zone map), so the plan may split morsels at those zones.
    pub fine_zones: bool,
}

/// A top-k zone reordering on `column`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct ZoneRankingHint {
    /// The ordering column.
    pub column: FieldOrdinal,
    /// Descending rather than ascending.
    pub descending: bool,
    /// Nulls sort first.
    pub nulls_first: bool,
}
