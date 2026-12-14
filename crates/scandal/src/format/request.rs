//! [`ExpansionRequest`]: what an engine asks of one query's scan of a plan node.

mod expansion;
mod file;
pub(crate) use expansion::{OpenSnapshot, SubtreeRequest};
mod predicates;
mod reduction;
use predicates::OpenPredicates;

#[cfg(test)]
mod tests;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use vortex_session::VortexSession;

use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail};

use super::IndexProbeCounters;
use crate::compile::blueprint::{MergeLaw, ResidualConjuncts};
use crate::compile::{Blueprint, CompiledConjunct};
use crate::format::LayoutDemand;
use crate::plan::{AggRequest, DeleteSource, FieldId, IoCx, LazyNode};

/// Query semantics that survive a restart. The compiled expression tree owns
/// every filter, output expression and projection dependency. A table type
/// resolves names when a file exposes a different schema.
#[derive(Clone, Debug)]
pub struct ScanSpec {
    pub(crate) blueprint: Arc<Blueprint>,
    table_dtype: Option<DType>,
    require_field_tables: bool,
    /// What the engine needs of the plan: a format honours each or fails the plan.
    pub needs: ScanNeeds,
    /// How the engine would like the plan laid out: a format may ignore any of it.
    pub tuning: ScanTuning,
    /// Rows deleted from the file by something outside it (an Iceberg deletion vector, say), as
    /// node row ordinals: row `n` is the `n`th row of [`LazyNode::row_count`].
    ///
    /// A format applies them to whatever part of the file it plans, wrapping each chunk it keeps
    /// in a [`crate::plan::Plan::Deleted`] over [`ChunkDeletes`] so pruning still works. A format
    /// that cannot place its chunks in file rows must fail the plan rather than ignore them.
    ///
    /// [`LazyNode::row_count`]: crate::plan::LazyNode::row_count
    /// [`ChunkDeletes`]: crate::plan::ChunkDeletes
    pub deletes: Option<Arc<dyn DeleteSource>>,
}

impl ScanSpec {
    /// The authoritative compiled query.
    #[must_use]
    pub const fn blueprint(&self) -> &Arc<Blueprint> {
        &self.blueprint
    }

    /// Bind an engine's compiled query with default requirements.
    #[must_use]
    pub fn new(blueprint: Arc<Blueprint>) -> Self {
        ScanSpec {
            blueprint,
            table_dtype: None,
            require_field_tables: false,
            needs: ScanNeeds::default(),
            tuning: ScanTuning::default(),
            deletes: None,
        }
    }

    /// Resolve the compiled dependencies against a table schema before file expansion.
    #[must_use]
    pub fn with_table_dtype(mut self, dtype: DType) -> Self {
        self.table_dtype = Some(dtype);
        self
    }

    /// Replaces what the request needs of the plan.
    #[must_use]
    pub fn with_needs(mut self, needs: ScanNeeds) -> Self {
        self.needs = needs;
        self
    }

    /// Replaces how the request would like the plan laid out.
    #[must_use]
    pub fn with_tuning(mut self, tuning: ScanTuning) -> Self {
        self.tuning = tuning;
        self
    }

    /// Deletes `deletes`, in file row ordinals, from the planned file.
    #[must_use]
    pub fn with_deletes(mut self, deletes: Arc<dyn DeleteSource>) -> Self {
        self.deletes = Some(deletes);
        self
    }

    /// Snapshot predicates for a standalone format operation, outside a scan.
    /// Reuse the result for every file in the operation. Call again to see
    /// later dynamic updates. Regular scans capture their own generations.
    #[must_use]
    pub fn for_expansion(&self, session: &VortexSession) -> ExpansionRequest {
        let mut request = self.clone().for_execution(session);
        request.open = OpenPredicates::snapshot(request.blueprint(), session);
        request
    }

    /// Workers bind the open predicates when planning the first region
    /// of a generation. Do not read a live predicate just to discard it.
    pub(crate) fn for_execution(self, session: &VortexSession) -> ExpansionRequest {
        ExpansionRequest {
            open: None,
            session: session.clone(),
            spec: self,
            demand: None,
            bound_merges: None,
            keep_opened: None,
            index_probes: None,
            pruned: None,
        }
    }
}

/// A snapshot for format expansion. A child can carry proofs and physical
/// ordinals that hold only inside that region. It cannot start a scan.
///
/// ```compile_fail,E0308
/// use scandal::format::{Layout, ExpansionRequest};
/// use scandal::OrderMode;
/// fn restart(layout: &Layout, expansion: ExpansionRequest) {
///     let _ = layout.plan(expansion, OrderMode::Unordered);
/// }
/// ```
#[derive(Clone, Debug)]
pub struct ExpansionRequest {
    spec: ScanSpec,
    session: VortexSession,
    demand: Option<Arc<LayoutDemand>>,
    /// Execution-local refinement of the compiled merge laws, indexed by
    /// output measure. No allocation when the physical input adds no proof.
    bound_merges: Option<Arc<[MergeLaw]>>,
    open: Option<Arc<OpenPredicates>>,
    pub(crate) keep_opened: Option<Arc<dyn super::KeepOpened>>,
    /// Where membership indexes credit probes for this execution.
    pub(crate) index_probes: Option<Arc<IndexProbeCounters>>,
    /// Where nodes count zones pruned while expanding.
    pub(crate) pruned: Option<Arc<PrunedZones>>,
}

impl ExpansionRequest {
    /// The compiled query. For scoped inputs and proofs use [Self::demand_for].
    #[must_use]
    pub(crate) fn blueprint(&self) -> &Arc<Blueprint> {
        self.spec.blueprint()
    }

    /// Whether the original output is a scalar aggregate. A grouped reduction
    /// or a narrowed projection cannot establish this from local demand.
    #[must_use]
    pub fn is_scalar_aggregate(&self) -> bool {
        self.spec.blueprint.is_aggregate()
    }

    /// Accounting shared with deferred probes created by this expansion.
    #[must_use]
    pub fn index_probes(&self) -> Option<&Arc<IndexProbeCounters>> {
        self.index_probes.as_ref()
    }

    /// Requirements in this region's physical coordinates.
    #[must_use]
    pub fn needs(&self) -> &ScanNeeds {
        &self.spec.needs
    }

    /// Layout preferences for this expansion.
    #[must_use]
    pub fn tuning(&self) -> &ScanTuning {
        &self.spec.tuning
    }

    /// File-relative deletes still owned by this region.
    #[must_use]
    pub fn deletes(&self) -> Option<&Arc<dyn DeleteSource>> {
        self.spec.deletes.as_ref()
    }

    /// Session used for predicate binding and evaluation in this execution.
    #[must_use]
    pub fn session(&self) -> &VortexSession {
        &self.session
    }

    pub(crate) fn clear_zone_order(&mut self) {
        self.spec.tuning.zone_order = None;
    }

    /// A rank key warrants keeping zones independently addressable when
    /// the consumer can tighten a predicate on that same column.
    #[must_use]
    pub fn ranks_dynamic_zones(&self) -> bool {
        self.spec
            .tuning
            .zone_order
            .is_some_and(|key| self.spec.needs.dynamic_zone_cols.contains(&key.column))
    }

    /// Whether the consumer needs to inspect fields before worker execution.
    #[must_use]
    pub fn requires_field_tables(&self) -> bool {
        self.spec.require_field_tables
            || self.spec.tuning.random_access
            || self.spec.needs.ordered.is_some()
            || !self.spec.needs.finest_zones.is_empty()
    }

    /// Predicates for opening this region, derived solely from the compiled query.
    #[must_use]
    pub fn open_conjuncts(&self) -> &[CompiledConjunct] {
        self.open
            .as_ref()
            .map_or(&self.spec.blueprint.conjuncts, |open| &open.all)
    }

    /// Static predicates in this region for attributing zone pruning.
    #[must_use]
    pub fn static_conjuncts(&self) -> &[CompiledConjunct] {
        self.open
            .as_ref()
            .and_then(|open| open.static_only.as_deref())
            .unwrap_or_else(|| self.open_conjuncts())
    }

    /// Whether this region includes predicates derived from live inputs.
    #[must_use]
    pub fn has_open_dynamic_conjuncts(&self) -> bool {
        self.open
            .as_ref()
            .is_some_and(|open| open.static_only.is_some())
    }

    /// Physical cuts used downstream must survive file expansion, even when
    /// no row address is projected.
    #[must_use]
    pub fn requires_positions(&self) -> bool {
        self.spec.needs.row_address
            || self
                .spec
                .needs
                .ordered
                .is_some_and(|order| order.verify_within_zones)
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
                .is_none_or(LayoutDemand::compaction_allowed)
    }

    /// Resolve the subtree demand, preserving any enclosing row restrictions.
    /// Even when whole zones can be skipped, rows inside a surviving zone must
    /// stay aligned with the file's deletion vector.
    #[must_use]
    pub fn demand_for(&self, dtype: &DType) -> Arc<LayoutDemand> {
        let mut demand = self
            .demand
            .clone()
            .unwrap_or_else(|| Arc::new(self.root_demand(dtype)));
        if self.spec.deletes.is_some()
            && (!demand.has_opaque_filters() || demand.compaction_allowed())
        {
            demand = Arc::new(Arc::unwrap_or_clone(demand).with_row_restriction());
        } else if self.requires_positions() && demand.compaction_allowed() {
            demand = Arc::new(Arc::unwrap_or_clone(demand).preserve_positions());
        }
        demand
    }

    fn root_demand(&self, dtype: &DType) -> LayoutDemand {
        let demand = LayoutDemand::from_snapshots(
            &self.spec.blueprint,
            self.spec.table_dtype.as_ref().unwrap_or(dtype),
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
        self.spec.deletes = None;
        self
    }

    /// Whether the scan answers this request of `node` from its metadata alone: an aggregate
    /// over every row, each of whose aggregates the node knows exactly. A node expanding a child
    /// it just opened leaves such a child lazy, so the scan folds it without reading.
    #[must_use]
    pub fn folds_from(&self, node: &dyn LazyNode) -> bool {
        self.summary_requests(
            self.spec.blueprint.residuals(&[]),
            self.spec.deletes.is_some(),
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
        if !self.spec.blueprint.is_aggregate()
            || pending_deletes
            || residuals.any_remaining()
            || self
                .demand
                .as_deref()
                .is_some_and(|demand| demand.has_opaque_filters())
        {
            return None;
        }
        Some(self.spec.blueprint.aggregates())
    }

    /// Counts the zones nodes prune while expanding in `pruned`.
    #[must_use]
    pub fn with_pruned(mut self, pruned: Arc<PrunedZones>) -> Self {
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
        io: &mut IoCx<'_>,
    ) -> VortexResult<Self> {
        if self.spec.deletes.is_some() {
            vortex_bail!(
                "combine external and table file deletes in the same physical domain before expansion"
            );
        }
        let deletes = if self.spec.needs.preload_deletes {
            deletes.preload(row_count, io).await?
        } else {
            deletes
        };
        let mut child = self.clone();
        child.spec.deletes = Some(deletes);
        Ok(child)
    }
}

/// Zones nodes pruned while expanding, before the scan saw them.
#[derive(Debug, Default)]
pub struct PrunedZones {
    static_zones: AtomicU64,
    dynamic_zones: AtomicU64,
}

impl PrunedZones {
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

/// What the engine needs of a plan beyond the rows its [`Blueprint`] selects: an order, zone
/// evidence it will ask for, row addresses.
///
/// The contract: a format honours every need, is trivially satisfied by its layout (a file of a
/// single zone is ordered on any column), or fails the plan. Ignoring a need can return wrong
/// rows (an unordered merge, addresses that skip pruned rows) or leave the engine without the
/// evidence it plans its next step from.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ScanNeeds {
    /// The engine reads rows in this order, so zones must come out in it.
    pub ordered: Option<OrderedScanHint>,
    /// Emit each row's address in the file; implies no open-time pruning, because addresses must
    /// cover the whole file.
    pub row_address: bool,
    /// The consumer applies deletes synchronously. Resolve file deletes before
    /// chunking, including for partitions that will be materialized on demand.
    pub preload_deletes: bool,
    /// Columns whose dynamic filters (join keys, top-k thresholds) tighten during the scan; the
    /// plan must keep per-zone evidence for them even when the open-time conjuncts need none.
    pub dynamic_zone_cols: Vec<FieldId>,
    /// Columns the engine will ask [`Plan::zone_aggregates`] of at
    /// [`ZoneGrain::Finest`](super::ZoneGrain::Finest) about the expanded plan, wanting the
    /// finest zones the file keeps (Parquet pages, say) rather than whatever it answers from what
    /// it holds. A file opened without them reads them while expanding and returns a plan that
    /// answers them, for every row the plan keeps.
    ///
    /// [`Plan::zone_aggregates`]: crate::plan::Plan::zone_aggregates
    pub finest_zones: Vec<FieldId>,
}

/// How the engine would like a plan laid out: morsel sizes, encodings, access pattern.
///
/// The contract: a format may honour any of these or ignore them all. Each changes only how the
/// plan is cut and encoded, never which rows or values it returns, so a format that ignores one
/// is slower at worst.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ScanTuning {
    /// Advisory preference for visiting promising regions first. This alone
    /// never requires finer partitioning or reading a zone map.
    pub zone_order: Option<ZoneOrderHint>,
    /// Workers that will scan the plan concurrently; formats size morsels to keep them busy.
    pub expected_workers: usize,
    /// Rows per morsel the engine prefers, overriding the format's default.
    pub target_morsel_rows: Option<u64>,
    /// Reads are expensive per request (object storage), so prefer few large morsels over many
    /// small ones.
    pub coarse_morsels: bool,
    /// The engine reads the plan by row address, a few rows at a time, rather than scanning it:
    /// the format should keep the finest units it can address (Parquet pages) separate.
    pub random_access: bool,
    /// The engine answers aggregates zone by zone from per-zone statistics where it can, so a
    /// format may keep zones whole in their own morsels; it folds whatever morsels it gets.
    pub zone_aggregation: bool,
    /// Extra columns to keep dictionary-encoded where the file is (a group-by key, say), so the
    /// engine can work on codes; it decodes whatever it gets.
    pub dict_cols: Vec<FieldId>,
}

/// An ordered scan: zones come out sorted on `column`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct OrderedScanHint {
    /// The leading sort column.
    pub column: FieldId,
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
pub struct ZoneOrderHint {
    /// The ordering column.
    pub column: FieldId,
    /// Descending rather than ascending.
    pub descending: bool,
    /// Nulls sort first.
    pub nulls_first: bool,
}
