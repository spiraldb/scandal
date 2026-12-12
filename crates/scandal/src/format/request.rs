//! [`ScanRequest`]: what an engine asks of one query's scan of a plan node.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use vortex_array::dtype::DType;
use vortex_error::VortexResult;

use super::IndexProbeCounters;
use crate::compile::{Blueprint, CompiledConjunct};
use crate::plan::{ColMask, DeleteSource, FieldId, LazyNode, ScanQuery};

/// One query's request to expand a plan node (a file, a directory, a table): the compiled query,
/// what the engine needs of the plan ([`ScanNeeds`]) and how it would like it laid out
/// ([`ScanTuning`]), what to delete and what to count.
///
/// The scan hands each [`crate::plan::LazyNode`] it expands the query's request with
/// [`Self::scan_query`] narrowed to that node; a node that expands its own children (a table
/// with per-file deletes) hands each the request it needs.
///
/// The [`Blueprint`] carries the projection, the filter the scan evaluates (including dynamic
/// conjuncts that tighten while it runs), and the emitted shape. A format prunes at open time with
/// [`Self::open_conjuncts`]. A format must honour [`Self::needs`], some of which change what the
/// plan holds ([`ScanNeeds::row_address`]); [`Self::tuning`] only changes how the plan is laid
/// out, never which rows it returns.
#[derive(Clone, Debug)]
pub struct ScanRequest {
    /// Execution-local callback for a deferred file open. Never retained by a layout.
    pub(crate) keep_opened: Option<Arc<dyn super::KeepOpened>>,
    /// The compiled projection, filter and emit.
    pub blueprint: Arc<Blueprint>,
    /// The query's static conjuncts, known before the scan started.
    pub static_conjuncts: Arc<[CompiledConjunct]>,
    /// The conjuncts to prune with at open time: the static ones plus a snapshot of the dynamic
    /// ones as they stand when the file opens.
    pub open_conjuncts: Arc<[CompiledConjunct]>,
    /// Whether [`Self::open_conjuncts`] holds dynamic conjuncts beyond the static ones, so zones
    /// it prunes past [`Self::static_conjuncts`] count as dynamically pruned.
    pub has_open_dynamic_conjuncts: bool,
    /// The blueprint as a [`ScanQuery`] resolved against the table's type, when the engine has
    /// one; a format resolves it against the file's type otherwise.
    pub scan_query: Option<Arc<ScanQuery>>,
    /// When set, the engine probes each zone with run-time membership predicates (join keys,
    /// `IN`-lists): the format keeps per-zone evidence addressable, attaches its own membership
    /// indexes (Parquet bloom filters, say) to it, and counts their probes here.
    pub index_probes: Option<Arc<IndexProbeCounters>>,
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
    /// Where nodes count the zones they prune while expanding, for scan telemetry.
    pub pruned: Option<Arc<PrunedZones>>,
}

impl ScanRequest {
    /// A request for `blueprint` that needs nothing beyond its rows, with default tuning, and prunes with all its conjuncts.
    #[must_use]
    pub fn new(blueprint: Arc<Blueprint>) -> Self {
        let conjuncts: Arc<[CompiledConjunct]> = Arc::from(blueprint.conjuncts.as_slice());
        Self {
            keep_opened: None,
            blueprint,
            static_conjuncts: Arc::clone(&conjuncts),
            open_conjuncts: conjuncts,
            has_open_dynamic_conjuncts: false,
            scan_query: None,
            index_probes: None,
            needs: ScanNeeds::default(),
            tuning: ScanTuning::default(),
            deletes: None,
            pruned: None,
        }
    }

    /// A request for `query` alone over rows of type `dtype`, for expanding a node directly
    /// rather than through a scan: an unfiltered blueprint reading every column.
    pub fn from_query(dtype: &DType, query: ScanQuery) -> VortexResult<Self> {
        let blueprint = Blueprint::compile(dtype, None, ColMask::all())?;
        Ok(Self::new(Arc::new(blueprint)).with_scan_query(Arc::new(query)))
    }

    /// [`Self::scan_query`], or the blueprint resolved against `dtype` when the engine gave none.
    #[must_use]
    pub fn query_for(&self, dtype: &DType) -> Arc<ScanQuery> {
        self.scan_query
            .clone()
            .unwrap_or_else(|| Arc::new(ScanQuery::from_blueprint(&self.blueprint, dtype)))
    }

    /// Fresh dynamic snapshots for execution, retaining the host's resolved
    /// field masks and ancestor constraints across each generation.
    pub(crate) fn expansion_query(&self, dtype: &DType) -> ScanQuery {
        let mut query = ScanQuery::from_blueprint(&self.blueprint, dtype);
        if let Some(resolved) = &self.scan_query {
            query.field_masks.clone_from(&resolved.field_masks);
            query.inherit_restrictions(resolved);
        }
        if self.needs.row_address {
            query = query.with_compaction_allowed(false);
        }
        query
    }

    /// The request for a node below the one this request was made for, that the scan needs only
    /// `query` of: the same needs, tuning and counters, without deletes, which address the rows of the
    /// node the request was made for.
    #[must_use]
    pub fn below(&self, query: Arc<ScanQuery>) -> Self {
        Self {
            scan_query: Some(query),
            deletes: None,
            ..self.clone()
        }
    }

    /// Whether the scan answers this request of `node` from its metadata alone: an aggregate
    /// over every row, each of whose aggregates the node knows exactly. A node expanding a child
    /// it just opened leaves such a child lazy, so the scan folds it without reading.
    #[must_use]
    pub fn folds_from(&self, node: &dyn LazyNode) -> bool {
        self.blueprint.is_aggregate()
            && self.blueprint.conjuncts.is_empty()
            && self.deletes.is_none()
            && self
                .blueprint
                .aggregates()
                .iter()
                .all(|request| node.summarize(request).is_some())
    }

    /// The request for `blueprint` instead, pruning with all its conjuncts and resolving its
    /// query against each node's type, while keeping the needs, tuning, deletes, index probes and
    /// pruned-zone counter: for a host that recompiles its blueprint once the plan's type is known.
    #[must_use]
    pub fn with_blueprint(self, blueprint: Arc<Blueprint>) -> Self {
        Self {
            keep_opened: self.keep_opened,
            index_probes: self.index_probes,
            needs: self.needs,
            tuning: self.tuning,
            deletes: self.deletes,
            pruned: self.pruned,
            ..Self::new(blueprint)
        }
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

    /// Prunes at open time with `static_conjuncts` and `open_conjuncts` rather than the
    /// blueprint's conjuncts; `has_open_dynamic_conjuncts` says whether `open_conjuncts` adds
    /// dynamic ones.
    #[must_use]
    pub fn with_pruning(
        mut self,
        static_conjuncts: Arc<[CompiledConjunct]>,
        open_conjuncts: Arc<[CompiledConjunct]>,
        has_open_dynamic_conjuncts: bool,
    ) -> Self {
        self.static_conjuncts = static_conjuncts;
        self.open_conjuncts = open_conjuncts;
        self.has_open_dynamic_conjuncts = has_open_dynamic_conjuncts;
        self
    }

    /// Resolves projection masks with `scan_query` rather than against the file's type.
    #[must_use]
    pub fn with_scan_query(mut self, scan_query: Arc<ScanQuery>) -> Self {
        self.scan_query = Some(scan_query);
        self
    }

    /// Asks the format to attach its membership indexes, counting their probes in `counters`.
    #[must_use]
    pub fn with_index_probes(mut self, counters: Arc<IndexProbeCounters>) -> Self {
        self.index_probes = Some(counters);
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
    /// The engine reorders zones by this column (top-k), so zones must keep per-zone evidence on
    /// it, at the finest grain the format splits.
    pub zone_order: Option<ZoneOrderHint>,
    /// Emit each row's address in the file; implies no open-time pruning, because addresses must
    /// cover the whole file.
    pub row_address: bool,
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
