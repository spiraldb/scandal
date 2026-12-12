//! [`ScanRequest`]: what an engine asks of one query's scan of a plan node.

mod expansion;
mod file;
pub(crate) use expansion::{Expansion, Region};
mod predicates;
mod reduction;
use predicates::OpenPredicates;

#[cfg(test)]
mod tests;

use std::ops::Deref;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail};
use vortex_expr::bound::and;

use super::IndexProbeCounters;
use crate::compile::blueprint::{MergeLaw, ResidualConjuncts};
use crate::compile::{Blueprint, CompiledConjunct};
use crate::plan::{AggRequest, DeleteSource, FieldId, IoCx, LazyNode, ScanQuery};

/// Query semantics that survive a restart. The compiled expression tree owns
/// every filter, output expression and projection dependency. A table type
/// resolves names when a file exposes a different schema.
#[derive(Clone, Debug)]
pub struct ScanSpec {
    pub(crate) blueprint: Arc<Blueprint>,
    table_dtype: Option<DType>,
    opaque: bool,
    preserve_positions: bool,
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

    pub(crate) fn bind(self) -> ScanRequest {
        ScanRequest {
            open: OpenPredicates::snapshot(&self.blueprint),
            spec: self,
            region: None,
            bound_merges: None,
            keep_opened: None,
            index_probes: None,
            pruned: None,
        }
    }
}

/// A query bound for expansion. Formats read the immutable [`ScanSpec`]
/// through the request and obtain a derived region view with [`Self::query_for`].
/// Counters and host callbacks belong only to this execution.
#[derive(Clone, Debug)]
pub struct ScanRequest {
    pub(crate) spec: ScanSpec,
    region: Option<Arc<ScanQuery>>,
    /// Execution-local refinement of the compiled merge laws, indexed by
    /// output measure. No allocation when the physical input adds no proof.
    bound_merges: Option<Arc<[MergeLaw]>>,
    open: Option<Arc<OpenPredicates>>,
    pub(crate) keep_opened: Option<Arc<dyn super::KeepOpened>>,
    /// Where membership indexes credit probes for this execution.
    pub index_probes: Option<Arc<IndexProbeCounters>>,
    /// Where nodes count zones pruned while expanding.
    pub pruned: Option<Arc<PrunedZones>>,
}

impl Deref for ScanRequest {
    type Target = ScanSpec;

    fn deref(&self) -> &Self::Target {
        &self.spec
    }
}

impl ScanRequest {
    /// A rank key warrants keeping zones independently addressable when
    /// the consumer can tighten a predicate on that same column.
    #[must_use]
    pub fn ranks_dynamic_zones(&self) -> bool {
        self.tuning
            .zone_order
            .is_some_and(|key| self.needs.dynamic_zone_cols.contains(&key.column))
    }

    /// Bind an engine's compiled query with default requirements.
    #[must_use]
    pub fn new(blueprint: Arc<Blueprint>) -> Self {
        ScanSpec {
            blueprint,
            table_dtype: None,
            opaque: false,
            preserve_positions: false,
            require_field_tables: false,
            needs: ScanNeeds::default(),
            tuning: ScanTuning::default(),
            deletes: None,
        }
        .bind()
    }

    /// The consumer rewrites field tables synchronously after expanding a file.
    /// Preserve lazy partitions, but expose each partition's fields when it is
    /// materialized. A positional scan alone does not require this.
    #[must_use]
    pub fn with_materialized_fields(mut self) -> Self {
        self.spec.require_field_tables = true;
        self
    }

    /// Whether the consumer needs to inspect fields before worker execution.
    #[must_use]
    pub fn requires_field_tables(&self) -> bool {
        self.require_field_tables
            || self.tuning.random_access
            || self.needs.ordered.is_some()
            || !self.needs.finest_zones.is_empty()
    }

    /// Resolve the compiled dependencies against a table schema before file expansion.
    #[must_use]
    pub fn with_table_dtype(mut self, dtype: DType) -> Self {
        self.spec.table_dtype = Some(dtype);
        self
    }

    /// Compile a standalone region for direct expansion. A view with no emit
    /// selects its demanded fields. Preserve pruning-only list semantics in the
    /// original view handed to the format.
    pub fn from_query(dtype: &DType, query: ScanQuery) -> VortexResult<Self> {
        let filter = query.filters.iter().cloned().reduce(and);
        let blueprint = match &query.output {
            Some(emit) => Blueprint::compile_emit(filter, emit.clone()),
            None => Blueprint::compile_masks(dtype, filter, &query.field_masks)?,
        };
        let mut request = Self::new(Arc::new(blueprint));
        request.spec.opaque = query.has_opaque_filters;
        request.spec.preserve_positions = !query.compaction_allowed();
        if query.output.is_none() {
            // A pruning-only subtree must not become a row-producing projection.
            let mut region = query;
            region.filters = request
                .open_conjuncts()
                .iter()
                .map(|c| c.eval.clone())
                .collect();
            request.region = Some(Arc::new(region));
        } else {
            request.spec.table_dtype = Some(dtype.clone());
        }
        Ok(request)
    }

    /// An expansion view may contain ancestor proofs that hold only for
    /// selected rows. It cannot authorize a new scan over an entire root.
    pub(crate) fn is_region(&self) -> bool {
        self.region.is_some()
    }

    /// Predicates for opening this region, derived solely from the compiled query.
    #[must_use]
    pub fn open_conjuncts(&self) -> &[CompiledConjunct] {
        self.open
            .as_ref()
            .map_or(&self.blueprint.conjuncts, |open| &open.all)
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
        self.needs.row_address
            || self.preserve_positions
            || self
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
                .region
                .as_deref()
                .is_none_or(ScanQuery::compaction_allowed)
    }

    /// Resolve the subtree query, preserving any enclosing row restrictions.
    /// Even when whole zones can be skipped, rows inside a surviving zone must
    /// stay aligned with the file's deletion vector.
    #[must_use]
    pub fn query_for(&self, dtype: &DType) -> Arc<ScanQuery> {
        let mut query = self.region.clone().unwrap_or_else(|| {
            let filters = self
                .open_conjuncts()
                .iter()
                .map(|c| c.eval.clone())
                .collect();
            Arc::new(self.restrict(ScanQuery::from_snapshots(
                &self.blueprint,
                self.table_dtype.as_ref().unwrap_or(dtype),
                filters,
            )))
        });
        if self.deletes.is_some() && (!query.has_opaque_filters || query.compaction_allowed()) {
            query = Arc::new(Arc::unwrap_or_clone(query).with_row_restriction());
        } else if self.requires_positions() && query.compaction_allowed() {
            query = Arc::new(Arc::unwrap_or_clone(query).with_compaction_allowed(false));
        }
        query
    }

    fn restrict(&self, query: ScanQuery) -> ScanQuery {
        let mut query = query
            .with_has_opaque_filters(self.opaque)
            .with_compaction_allowed(!self.requires_positions());
        if let Some(parent) = &self.region {
            query.inherit_restrictions(parent);
        }
        query
    }

    /// Use after a format has incorporated this file's deletes into its physical plan.
    /// Reapplying the mask to a compacted child would use the wrong coordinates.
    #[must_use]
    pub fn after_file_expansion(mut self) -> Self {
        self.spec.deletes = None;
        self
    }

    /// Whether the scan answers this request of `node` from its metadata alone: an aggregate
    /// over every row, each of whose aggregates the node knows exactly. A node expanding a child
    /// it just opened leaves such a child lazy, so the scan folds it without reading.
    #[must_use]
    pub fn folds_from(&self, node: &dyn LazyNode) -> bool {
        self.summary_requests(self.blueprint.residuals(&[]), self.deletes.is_some())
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
        if !self.blueprint.is_aggregate()
            || pending_deletes
            || residuals.any_remaining()
            || self.opaque
            || self
                .region
                .as_deref()
                .is_some_and(|query| query.has_opaque_filters)
        {
            return None;
        }
        Some(self.blueprint.aggregates())
    }

    /// The request for `blueprint` instead, pruning with all its conjuncts and resolving its
    /// query against each node's type, while keeping the needs, tuning, deletes, index probes and
    /// pruned-zone counter: for a host that recompiles its blueprint once the plan's type is known.
    #[must_use]
    pub fn with_blueprint(mut self, blueprint: Arc<Blueprint>) -> Self {
        if let Some(parent) = self.region.take() {
            self.spec.opaque |= parent.has_opaque_filters;
            self.spec.preserve_positions |= !parent.compaction_allowed();
        }
        self.open = OpenPredicates::snapshot(&blueprint);
        self.spec.table_dtype = None;
        self.bound_merges = None;
        self.spec.blueprint = blueprint;
        self
    }

    /// Counts the zones nodes prune while expanding in `pruned`.
    #[must_use]
    pub fn with_pruned(mut self, pruned: Arc<PrunedZones>) -> Self {
        self.pruned = Some(pruned);
        self
    }

    /// Credits `static_zones` pruned by static conjuncts and `dynamic_zones` pruned beyond them
    /// by dynamic ones to [`Self::pruned`].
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

    /// Replaces what the request needs of the plan.
    #[must_use]
    pub fn with_needs(mut self, needs: ScanNeeds) -> Self {
        self.spec.needs = needs;
        self
    }

    /// Replaces how the request would like the plan laid out.
    #[must_use]
    pub fn with_tuning(mut self, tuning: ScanTuning) -> Self {
        self.spec.tuning = tuning;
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
        if self.deletes.is_some() {
            vortex_bail!(
                "combine external and table file deletes in the same physical domain before expansion"
            );
        }
        let deletes = if self.needs.preload_deletes {
            deletes.preload(row_count, io).await?
        } else {
            deletes
        };
        Ok(self.clone().with_deletes(deletes))
    }

    /// Deletes `deletes`, in file row ordinals, from the planned file.
    #[must_use]
    pub fn with_deletes(mut self, deletes: Arc<dyn DeleteSource>) -> Self {
        self.spec.deletes = Some(deletes);
        self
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
