//! [`FileScanRequest`]: what an engine asks of one file's scan.

use std::sync::Arc;

use super::IndexProbeCounters;
use crate::compile::{Blueprint, CompiledConjunct};
use crate::plan::{DeleteSource, FieldId, ScanQuery};

/// One query's request to scan a file: the compiled query plus the engine's [`ScanHints`].
///
/// The [`Blueprint`] carries the projection, the filter the scan evaluates (including dynamic
/// conjuncts that tighten while it runs), and the emitted shape. A format prunes at open time with
/// [`Self::open_conjuncts`]. A format must return the same rows for a
/// request whatever its hints say; hints only change how the plan is laid out.
#[derive(Clone, Debug)]
pub struct FileScanRequest {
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
    /// How the engine will consume the plan.
    pub hints: ScanHints,
    /// Rows deleted from the file by something outside it (an Iceberg deletion vector, say), as
    /// file row ordinals: row `n` is the `n`th row of [`ScanSource::row_count`].
    ///
    /// A format applies them to whatever part of the file it plans, wrapping each chunk it keeps
    /// in a [`crate::plan::Plan::Deleted`] over [`ChunkDeletes`] so pruning still works. A format
    /// that cannot place its chunks in file rows must fail the plan rather than ignore them.
    ///
    /// [`ScanSource::row_count`]: crate::source::ScanSource::row_count
    /// [`ChunkDeletes`]: crate::plan::ChunkDeletes
    pub deletes: Option<Arc<dyn DeleteSource>>,
}

impl FileScanRequest {
    /// A request for `blueprint` with default hints that prunes with all its conjuncts.
    #[must_use]
    pub fn new(blueprint: Arc<Blueprint>) -> Self {
        let conjuncts: Arc<[CompiledConjunct]> = Arc::from(blueprint.conjuncts.as_slice());
        Self {
            blueprint,
            static_conjuncts: Arc::clone(&conjuncts),
            open_conjuncts: conjuncts,
            has_open_dynamic_conjuncts: false,
            scan_query: None,
            index_probes: None,
            hints: ScanHints::default(),
            deletes: None,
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

    /// Replaces the request's hints.
    #[must_use]
    pub fn with_hints(mut self, hints: ScanHints) -> Self {
        self.hints = hints;
        self
    }

    /// Deletes `deletes`, in file row ordinals, from the planned file.
    #[must_use]
    pub fn with_deletes(mut self, deletes: Arc<dyn DeleteSource>) -> Self {
        self.deletes = Some(deletes);
        self
    }
}

/// What the engine knows about how it will consume a plan, which the format cannot derive from
/// the [`Blueprint`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ScanHints {
    /// Workers that will scan the plan concurrently; formats size morsels to keep them busy.
    pub expected_workers: usize,
    /// Rows per morsel the engine prefers, overriding the format's default.
    pub target_morsel_rows: Option<u64>,
    /// Reads are expensive per request (object storage), so prefer few large morsels over many
    /// small ones.
    pub coarse_morsels: bool,
    /// The engine answers aggregates zone by zone from per-zone statistics where it can, so a
    /// format may keep zones whole in their own morsels.
    pub zone_aggregation: bool,
    /// The engine reads the plan by row address, a few rows at a time, rather than scanning it:
    /// the format should keep the finest units it can address (Parquet pages) separate.
    pub random_access: bool,
    /// Columns whose dynamic filters (join keys, top-k thresholds) tighten during the scan; the
    /// plan must keep per-zone evidence for them even when the open-time conjuncts need none.
    pub dynamic_zone_cols: Vec<FieldId>,
    /// Columns the engine will ask [`ScanSource::zone_aggregates`] of at
    /// [`ZoneGrain::Finest`](super::ZoneGrain::Finest) about the planned rows, wanting the finest
    /// zones the source keeps (Parquet pages, say) rather than whatever it answers from what it
    /// holds. A file opened without them reads them while planning and answers through
    /// [`FilePlan::zones`](crate::source::FilePlan::zones), for every row the plan keeps.
    ///
    /// [`ScanSource::zone_aggregates`]: crate::source::ScanSource::zone_aggregates
    pub finest_zones: Vec<FieldId>,
    /// Extra columns to keep dictionary-encoded, such as a group-by key.
    pub dict_cols: Vec<FieldId>,
    /// The engine reads rows in this order, so zones must come out in it.
    pub ordered: Option<OrderedScanHint>,
    /// The engine reorders zones by this column (top-k), so zones must be fine-grained on it.
    pub zone_order: Option<ZoneOrderHint>,
    /// Emit each row's address in the file; implies no open-time pruning, because addresses must
    /// cover the whole file.
    pub row_address: bool,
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
