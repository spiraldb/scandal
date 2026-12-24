use crate::compile::evidence::{ProofColumn, ZoneFacts};
use crate::kernel::RowSet;
use crate::plan::{
    AggRequest, ColumnSelection, FieldOrdinal, IoContext, MetadataRequest, RowSpan, ZoneBounds,
    ZoneSelection,
};
use futures::future::BoxFuture;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::VortexResult;

/// Per-conjunct satisfaction state carried across pending subtrees and `Morsel`s (`0` heap allocs on `None`/`All`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum ConjunctSatisfaction {
    /// No rows in the current scope are proven satisfied yet.
    #[default]
    None,
    /// Every surviving row in the current scope is proven satisfied (`0` filter I/O and `0` filter CPU).
    All,
    /// Satisfied by a dynamic conjunct at `dyn_gen`; degrades to `None` as soon as `version() != dyn_gen`.
    AllAtGen(u64),
    /// No scan residual for this morsel. The host rechecks this term.
    /// This is never evidence that any row satisfied the predicate.
    Omitted(Option<u64>),
    /// Strict subset of rows proven satisfied (e.g. 9 interior zones satisfied, 1 boundary zone unsatisfied).
    Partial(RowSet),
}

impl ConjunctSatisfaction {
    /// Only read the generation for a proof that depends on it.
    pub(crate) fn covers_at(&self, version: impl FnOnce() -> Option<u64>) -> bool {
        match self {
            Self::All => true,
            Self::AllAtGen(generation) => version() == Some(*generation),
            Self::Omitted(generation) => version() == *generation,
            Self::None | Self::Partial(_) => false,
        }
    }

    /// Constructs `AllAtGen(g)` for dynamic conjuncts and `All` for static conjuncts.
    #[inline]
    #[must_use]
    pub const fn satisfied_for(dyn_gen: Option<u64>) -> Self {
        match dyn_gen {
            Some(g) => Self::AllAtGen(g),
            None => Self::All,
        }
    }

    /// Returns `true` iff every surviving row is already proven satisfied.
    #[inline]
    #[must_use]
    pub const fn is_all(&self) -> bool {
        matches!(self, Self::All | Self::AllAtGen(_))
    }

    /// Returns `true` iff no rows are proven satisfied.
    #[inline]
    #[must_use]
    pub const fn is_none(&self) -> bool {
        matches!(self, Self::None)
    }

    /// Returns the rows inside `active_rows` that still require residual predicate evaluation.
    #[must_use]
    pub fn unsatisfied_rows(&self, active_rows: &RowSet) -> RowSet {
        match self {
            Self::None | Self::Omitted(_) => active_rows.clone(),
            Self::All | Self::AllAtGen(_) => RowSet::empty(),
            Self::Partial(sat) => active_rows.difference(sat),
        }
    }

    /// Unions `newly_satisfied` into `self` and upgrades to `Self::All` if all `active_rows` are covered.
    pub fn merge_satisfied(&mut self, newly_satisfied: &RowSet, active_rows: &RowSet) {
        if self.is_all() || newly_satisfied.is_empty() {
            return;
        }
        let combined = match self {
            Self::None | Self::Omitted(_) => newly_satisfied.intersect(active_rows),
            Self::All | Self::AllAtGen(_) => return,
            Self::Partial(prev) => prev.union(newly_satisfied).intersect(active_rows),
        };
        if combined.is_empty() {
            *self = Self::None;
        } else if combined.len() == active_rows.len() {
            *self = Self::All;
        } else {
            *self = Self::Partial(combined);
        }
    }

    /// Slices and left-shifts `self` into child window `[offset..end)` with `local_live` surviving rows.
    #[must_use]
    pub fn slice_to_window(&self, offset: u64, end: u64, local_live: &RowSet) -> Self {
        match self {
            Self::None | Self::Omitted(_) => Self::None,
            Self::All => Self::All,
            Self::AllAtGen(g) => Self::AllAtGen(*g),
            Self::Partial(sat) => {
                // A subtree can retain the owner's coordinates. Clip before
                // intersecting two fragmented masks so each claim only touches
                // the proof runs that overlap its live rows.
                let shifted = if offset == 0 {
                    let Some(rows) = local_live.bounds() else {
                        return Self::None;
                    };
                    sat.intersect_range(rows.start..rows.end.min(end))
                } else {
                    RowSpan::new(offset..end).selection_to_local(sat)
                };
                let relevant = shifted.intersect(local_live);
                if relevant.is_empty() {
                    Self::None
                } else if relevant.len() == local_live.len() {
                    Self::All
                } else {
                    Self::Partial(relevant)
                }
            }
        }
    }
}

/// Cost classification of a [`SecondaryIndex`] for the two-factor Tier-1 `eval_index` ROI gate.
/// Prefer resident inputs, then smaller transfers, when any one proof may suffice.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub enum EvidenceCost {
    /// Zero-I/O in-memory metadata (Parquet footer/ColumnIndex, preloaded Vortex stats).
    #[default]
    InMemory,
    /// Secondary index or external stats requiring `estimated_bytes` of physical I/O.
    RequiresIo { estimated_bytes: usize },
}

/// Row-level narrowing evidence returned by [`SecondaryIndex::eval_index`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum IndexEvidence {
    /// Index cannot narrow this conjunct.
    #[default]
    Unknown,
    /// Superset of matching rows (false positives possible, e.g. Bloom/N-gram -> residual filter runs on candidates).
    Candidates(RowSet),
    /// Exact matching rows (zero false positives, e.g. B-Tree/Roaring bitmap -> conjunct is 100% satisfied on `Exact`).
    Exact(RowSet),
}

impl IndexEvidence {
    /// A lookup uses the child's coordinates even when the child is a window
    /// into a file. Never clip a malformed answer and then treat it as proof.
    pub(crate) fn within_child(self, row_count: u64) -> Self {
        match &self {
            Self::Candidates(rows) | Self::Exact(rows)
                if rows.checked_row_count_within(row_count).is_none() =>
            {
                Self::Unknown
            }
            _ => self,
        }
    }
}

/// Predicate-bound, live-priced secondary-index probe.
///
/// Created once per `(SecondaryIndex, BoundExpression)` via [`SecondaryIndex::bind_index`],
/// allowing bloom filters, roaring bitmaps, or inverted indexes to parse the expression and
/// hash/encode membership keys once while always pricing [`Self::cost`] live against current
/// cache state (never cached stale across reprices).
pub trait BoundIndex: Send + Sync + fmt::Debug + 'static {
    /// Current cost to evaluate this bound probe (`None` if no longer usable).
    /// Queried live at planning and on every reprice.
    fn cost(&self) -> Option<EvidenceCost>;

    /// Evaluates the bound probe over child-local `rows`.
    fn eval<'a>(
        &'a self,
        rows: Range<u64>,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<IndexEvidence>>;
}

/// Batched zone-stat request passed to [`ZoneSource::bind_zone_stats`].
#[derive(Copy, Clone, Debug)]
pub struct ZoneStatRequest<'a> {
    pub input: &'a BoundExpression,
    pub agg: &'a AggregateFnRef,
    pub stat_dtype: &'a DType,
}

/// Evidence supplied in the physical row domain of the root plan. Core
/// binds a source only for a verified span, as that subtree becomes ready.
/// Binding must be synchronous and must not read payloads or enumerate the
/// rest of the root. Return None for uncovered spans. Source coordinates
/// start at zero within the supplied range.
pub trait RootIndex: Send + Sync + fmt::Debug + 'static {
    /// Describe evidence for precisely these absolute physical rows.
    /// The caller must verify this index belongs to the immutable root
    /// snapshot before registering it. A matching extent alone is insufficient.
    fn bind_physical_rows(self: Arc<Self>, rows: Range<u64>) -> Option<Arc<dyn SecondaryIndex>>;
}

/// An owned CPU evaluation over resident metadata. Return one column per
/// request, with one optional answer per selected physical zone in order.
pub type ResidentAggregates =
    Box<dyn FnOnce(&mut ExecutionCtx) -> VortexResult<Vec<Vec<Option<Scalar>>>> + Send>;

/// Statistics over a partition of the child’s physical row domain.
pub trait ZoneSource: Send + Sync + fmt::Debug + 'static {
    /// Return a cheap owned view when [Self::resident_proof_column] supplies
    /// all statistics and aggregate partials. The default batch methods then
    /// acquire facts, validate boundaries and evaluate on the CPU executor.
    /// Share the same metadata and caches across views. Sources needing I/O
    /// or custom bindings should implement the corresponding callbacks.
    fn resident_snapshot(&self) -> Option<Arc<dyn ZoneSource>> {
        None
    }

    /// Offer substantial evaluation over already available inputs as an
    /// owned CPU operation. Do not issue reads, poll I/O or block in it.
    /// A source without a separate kernel may use the ordinary batch API.
    fn resident_aggregates(
        self: Arc<Self>,
        requests: &[AggRequest],
        live: &ZoneSelection,
    ) -> Option<ResidentAggregates> {
        Some(ZoneFacts::aggregate_job(
            self.resident_snapshot()?,
            requests,
            live,
        ))
    }

    /// Return the same partition as [Self::zone_bounds] when it is already
    /// part of the layout. Never decode metadata or allocate to supply it.
    /// Absence defers discovery and says nothing about the cost of the stats.
    fn known_zone_bounds(&self) -> Option<ZoneBounds> {
        None
    }

    /// Supports both fixed Vortex `rows_per_zone` and ragged Parquet `ColumnIndex` page spans.
    /// Root and field acquisition can discover this partition on compute.
    /// Keep subsequent access cheap. The default binder borrows resident
    /// facts on the driver. If obtaining facts or boundaries requires work,
    /// supply [Self::resident_snapshot] or override both binding methods.
    fn zone_bounds(&self) -> ZoneBounds;

    /// Restrict this source to a contiguous interval of its current rows.
    /// Return a fresh zero-based view that can still acquire its own evidence.
    /// Never fetch or decode anything here. By default a split can preserve
    /// only resident column facts, with exactness weakened on clipped edges.
    fn window(&self, _rows: Range<u64>) -> Option<Arc<dyn ZoneSource>> {
        None
    }

    /// Resident statistics for this exact layout snapshot, physical row mapping,
    /// and `input` (`None` requests physical row counts). May return columnar
    /// [`ProofColumn::Table`] (avoiding scalar materialization on proofs) or
    /// [`ProofColumn::Facts`]. Never cache request masks, dynamic expressions,
    /// or proofs here, and never acquire missing evidence.
    ///
    /// A window or new zone partition must project its own facts, even if the
    /// number of zones did not change. Formats with asynchronous acquisition
    /// can still override the batch APIs.
    fn resident_proof_column(
        &self,
        _input: Option<&BoundExpression>,
    ) -> VortexResult<Option<ProofColumn>> {
        Ok(None)
    }

    /// Whether an ordered scan must explicitly request these physical
    /// boundaries. Clipping an interval preserves that requirement.
    fn requires_fine_zones(&self) -> bool {
        false
    }

    /// Optional, resident zone ranking hints for a directional bound or null
    /// count. Return one entry per requested zone in request order, with None
    /// for unknowns. Never use these hints to skip rows or answer aggregates.
    /// Implement this only if the requested entries can be accessed directly,
    /// even before zone discovery. Unknown ordinals must be safe to probe.
    /// Providers can delegate to [`ZoneFacts::zone_ranking_hints`](crate::compile::evidence::ZoneFacts::zone_ranking_hints).
    /// Scoring never polls `eval_aggregate` or requires discovery of all zones.
    fn zone_ranking_hints(
        &self,
        _req: &MetadataRequest,
        _zones: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        None
    }

    /// Batched zone-stat binding resolving all stat requests for a proof wave in one call.
    /// Return one entry per request, in order, using `None` where a column is unavailable.
    /// A length mismatch invalidates the batch because the remaining columns cannot be identified.
    ///
    /// An owned resident snapshot binds the entire batch in one job. Otherwise
    /// the default binds each request from [`Self::resident_proof_column`].
    fn bind_zone_stats<'a>(
        &'a self,
        requests: &'a [ZoneStatRequest<'a>],
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<ArrayRef>>>> {
        if let Some(source) = self.resident_snapshot() {
            return ZoneFacts::bind_batch(source, requests, io);
        }
        Box::pin(async move {
            let mut bounds = None;
            let mut out = Vec::with_capacity(requests.len());
            for req in requests {
                let Some(column) = self.resident_proof_column(Some(req.input))? else {
                    out.push(None);
                    continue;
                };
                let bounds = bounds.get_or_insert_with(|| self.zone_bounds());
                if !io.inline_compute() {
                    let input = req.input.clone();
                    let agg = req.agg.clone();
                    let stat_dtype = req.stat_dtype.clone();
                    let bounds = bounds.clone();
                    out.push(
                        io.compute(move |ctx| {
                            if !column.matches_bounds(&bounds) {
                                return Ok(None);
                            }
                            column.bind(
                                ZoneStatRequest {
                                    input: &input,
                                    agg: &agg,
                                    stat_dtype: &stat_dtype,
                                },
                                ctx,
                            )
                        })
                        .await?,
                    );
                } else if !column.matches_bounds(bounds) {
                    out.push(None);
                } else {
                    match &column {
                        ProofColumn::Facts(facts) => out.push(facts.bind(*req)?),
                        ProofColumn::Table { .. } => {
                            let mut ctx =
                                crate::compile::EvidenceEvaluator::pruning_execution_ctx();
                            out.push(column.bind(*req, &mut ctx)?);
                        }
                    }
                }
            }
            Ok(out)
        })
    }

    /// Synchronous cache probe for a static zone proof (`falsify_proof` / `satisfy_proof`).
    /// Returns `Some(mask)` in O(1) when already cached.
    fn try_cached_proof(
        &self,
        _proof: &BoundExpression,
        _bounds: &ZoneBounds,
    ) -> Option<vortex_mask::Mask> {
        None
    }

    /// Evaluates multiple aggregate requests over `live_zones` in one call.
    /// Return one compact column per request, in request order, with exactly
    /// [`ZoneSelection::selected_count`] entries per column (`None` for unavailable states).
    ///
    /// An owned resident snapshot evaluates the entire batch in one job. Otherwise
    /// the default evaluates each request from [`Self::resident_proof_column`].
    fn eval_aggregates<'a>(
        &'a self,
        reqs: &'a [AggRequest],
        live_zones: &'a ZoneSelection,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Vec<Option<Scalar>>>>> {
        if let Some(source) = self.resident_snapshot() {
            return Box::pin(io.compute(ZoneFacts::aggregate_job(source, reqs, live_zones)));
        }
        Box::pin(async move {
            let mut out = Vec::with_capacity(reqs.len());
            for req in reqs {
                let column = self.resident_proof_column(req.input())?;
                let bounds = column.as_ref().map(|_| self.zone_bounds());
                let req = req.clone();
                let live = live_zones.clone();
                out.push(
                    io.compute(move |ctx| {
                        Ok(match (column, bounds) {
                            (Some(column), Some(bounds)) if column.matches_bounds(&bounds) => {
                                let facts = column.facts(ctx)?;
                                facts.partials(&req, &live)
                            }
                            _ => vec![None; live.selected_count()],
                        })
                    })
                    .await?,
                );
            }
            Ok(out)
        })
    }

    /// Cost to acquire statistics for `columns`. Resident stats require no I/O.
    /// Charge a predicate only for its own physical dependencies; sources with
    /// one indivisible table share the same cost for every binding.
    /// A resident result must include all possible continuations.
    fn zone_stat_cost(&self, _columns: &ColumnSelection) -> Option<EvidenceCost> {
        Some(EvidenceCost::InMemory)
    }
}

impl dyn ZoneSource {
    /// Convenience helper querying [`ZoneSource::zone_stat_cost`] across all columns.
    #[must_use]
    pub fn zone_stat_cost_all(&self) -> Option<EvidenceCost> {
        self.zone_stat_cost(&ColumnSelection::all())
    }

    /// Convenience wrapper materializing [`ZoneSource::resident_proof_column`] as [`ZoneFacts`].
    /// Zero-cost when the column is already [`ProofColumn::Facts`].
    pub fn resident_zone_facts(
        &self,
        input: Option<&BoundExpression>,
    ) -> VortexResult<Option<Arc<ZoneFacts>>> {
        let Some(column) = self.resident_proof_column(input)? else {
            return Ok(None);
        };
        match column {
            ProofColumn::Facts(facts) => Ok(Some(facts)),
            table @ ProofColumn::Table { .. } => {
                let mut ctx = crate::compile::EvidenceEvaluator::pruning_execution_ctx();
                table.facts(&mut ctx).map(Some)
            }
        }
    }
    /// Convenience wrapper over [`ZoneSource::bind_zone_stats`] for a single stat request.
    pub fn bind_zone_stat<'a>(
        &'a self,
        input: &'a BoundExpression,
        agg: &'a AggregateFnRef,
        stat_dtype: &'a DType,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Option<ArrayRef>>> {
        Box::pin(async move {
            let request = ZoneStatRequest {
                input,
                agg,
                stat_dtype,
            };
            Ok(self
                .bind_zone_stats(std::slice::from_ref(&request), io)
                .await?
                .pop()
                .flatten())
        })
    }

    /// Convenience wrapper over [`ZoneSource::eval_aggregates`] for a single aggregate request.
    pub fn eval_aggregate<'a>(
        &'a self,
        req: &'a AggRequest,
        live_zones: &'a ZoneSelection,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<Scalar>>>> {
        Box::pin(async move {
            Ok(self
                .eval_aggregates(std::slice::from_ref(req), live_zones, io)
                .await?
                .pop()
                .unwrap_or_default())
        })
    }
}

/// Predicate lookup bound to the exact snapshot and physical row mapping of
/// its child. Providers must preserve uncovered rows and return child-local
/// sets, irrespective of posting order or duplicates. A changed mapping
/// requires a new binding. Decline if snapshot or coordinates are uncertain.
pub trait SecondaryIndex: Send + Sync + fmt::Debug + 'static {
    /// Resident capability only. This does not authorize a probe or
    /// describe candidate rows.
    fn has_membership_index(&self, _column: FieldOrdinal) -> bool {
        false
    }

    /// Opt in to index lookups after file schema projection. Binding and
    /// evaluation must resolve columns by name and type, never by request
    /// ordinal. The projection translates unchanged referenced fields into
    /// physical coordinates and forwards `bind_index`, without forwarding
    /// cached proofs.
    fn supports_projected_index(&self) -> bool {
        false
    }

    /// Bind this index to `predicate`, returning a reusable, live-priced [`BoundIndex`]
    /// when this index can evaluate `predicate`, or `None` if unsupported.
    ///
    /// Returning `None` (the default) ensures statistics-only sources never compete
    /// with a real acquisition. Concurrent misses may bind independently, so callbacks
    /// must tolerate redundant calls.
    fn bind_index(&self, _predicate: &BoundExpression) -> Option<Box<dyn BoundIndex>> {
        None
    }
}
