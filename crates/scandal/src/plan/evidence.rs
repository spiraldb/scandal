use crate::compile::evidence::{ZoneFacts, ZoneTable};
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
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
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

/// Stateful, pre-prepared secondary-index probe bound to a single [`crate::compile::CompiledConjunct`].
///
/// Created once per `(SecondaryIndex, CompiledConjunct)` via [`SecondaryIndex::prepare_index`],
/// allowing bloom filters, roaring bitmaps, or inverted indexes to hash `EqSet` / `IN`-list keys
/// once instead of re-parsing the expression and re-hashing on every row group or morsel.
pub trait PreparedIndex: Send + Sync + fmt::Debug + 'static {
    /// Evaluates the prepared index over `row_range`.
    fn eval<'a>(
        &'a self,
        row_range: Range<u64>,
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
    /// Return a cheap owned view when [Self::resident_zone_facts] supplies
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

    /// Resident statistics for this exact layout snapshot, physical row mapping
    /// and input (None requests physical row counts). Never cache request masks,
    /// dynamic expressions or proofs here. A window or new zone partition must
    /// project its own facts, even if the number of zones did not change.
    /// Formats with asynchronous acquisition can still override the batch APIs.
    fn resident_zone_facts(
        &self,
        _input: Option<&BoundExpression>,
    ) -> VortexResult<Option<Arc<ZoneFacts>>> {
        Ok(None)
    }

    /// Optional columnar alternative to resident facts for proofs. The table
    /// must cover this exact input and partition, including any clipped edges.
    /// Never acquire missing evidence here.
    fn resident_zone_table(
        &self,
        _input: &BoundExpression,
    ) -> VortexResult<Option<Arc<dyn ZoneTable>>> {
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

    /// Binds an abstract `StatFn(input, agg)` request to an `N_zones`-length `ArrayRef`
    /// (`Ok(None)` when this statistic is unavailable, which safely binds to typed `NULL`).
    fn bind_zone_stat<'a>(
        &'a self,
        input: &'a BoundExpression,
        agg: &'a AggregateFnRef,
        stat_dtype: &'a DType,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Option<ArrayRef>>> {
        if let Some(source) = self.resident_snapshot() {
            let request = ZoneStatRequest {
                input,
                agg,
                stat_dtype,
            };
            let batch = ZoneFacts::bind_batch(source, &[request], io);
            return Box::pin(async move { Ok(batch.await?.pop().flatten()) });
        }
        Box::pin(async move {
            let Some(facts) = self.resident_zone_facts(Some(input))? else {
                return Ok(None);
            };
            let bounds = self.zone_bounds();
            if !io.inline_compute() {
                let input = input.clone();
                let agg = agg.clone();
                let stat_dtype = stat_dtype.clone();
                return io
                    .compute(move |_| {
                        if !facts.matches_bounds(&bounds) {
                            return Ok(None);
                        }
                        facts.bind(ZoneStatRequest {
                            input: &input,
                            agg: &agg,
                            stat_dtype: &stat_dtype,
                        })
                    })
                    .await;
            }
            if !facts.matches_bounds(&bounds) {
                return Ok(None);
            }
            facts.bind(ZoneStatRequest {
                input,
                agg,
                stat_dtype,
            })
        })
    }

    /// Batched variant of [`Self::bind_zone_stat`] that resolves all stat requests for a proof
    /// wave in one call. Return one entry per request, in order, using
    /// `None` where a column is unavailable. A length mismatch invalidates
    /// the batch because the remaining columns cannot be identified.
    ///
    /// An owned resident snapshot binds the entire batch in one job. Otherwise
    /// the default delegates sequentially to [`Self::bind_zone_stat`].
    fn bind_zone_stats<'a>(
        &'a self,
        requests: &'a [ZoneStatRequest<'a>],
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<ArrayRef>>>> {
        if let Some(source) = self.resident_snapshot() {
            return ZoneFacts::bind_batch(source, requests, io);
        }
        Box::pin(async move {
            let mut out = Vec::with_capacity(requests.len());
            for req in requests {
                out.push(
                    self.bind_zone_stat(req.input, req.agg, req.stat_dtype, io)
                        .await?,
                );
            }
            Ok(out)
        })
    }

    /// Synchronous cache probe for a static zone proof (`falsify_proof` / `satisfy_proof`)
    /// matching [`Self::eval_proof_cached`]. Returns `Some(mask)` in O(1) when already cached.
    fn try_cached_proof(
        &self,
        _proof: &BoundExpression,
        _bounds: &ZoneBounds,
    ) -> Option<vortex_mask::Mask> {
        None
    }

    /// Optional source-level cached proof evaluation (e.g. evaluating a static `ZonedLayout`
    /// proof once across the entire file and slicing per morsel). Returning `Ok(None)` falls back
    /// to standard per-morsel `EvidenceEvaluator::eval_proof_uncached`.
    fn eval_proof_cached<'a>(
        &'a self,
        _proof: &'a BoundExpression,
        _bounds: &'a ZoneBounds,
        _io: &'a mut IoContext<'_>,
        _ctx: &'a mut vortex_array::ExecutionCtx,
    ) -> Option<BoxFuture<'a, VortexResult<Option<vortex_mask::Mask>>>> {
        None
    }

    /// Return one partial state per requested zone, in the order of
    /// [`ZoneSelection::ordinals`]. Use `None` for an unavailable state.
    /// Unrequested zones have no entry. The answer must contain exactly
    /// [`ZoneSelection::selected_count`] entries.
    fn eval_aggregate<'a>(
        &'a self,
        req: &'a AggRequest,
        live_zones: &'a ZoneSelection,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<Scalar>>>> {
        if let Some(source) = self.resident_snapshot() {
            let job = ZoneFacts::aggregate_job(source, std::slice::from_ref(req), live_zones);
            let batch = io.compute(job);
            return Box::pin(async move { Ok(batch.await?.pop().unwrap_or_default()) });
        }
        Box::pin(async move {
            let facts = self.resident_zone_facts(req.input())?;
            let bounds = facts.as_ref().map(|_| self.zone_bounds());
            let req = req.clone();
            let live = live_zones.clone();
            io.compute(move |_| {
                Ok(match (facts, bounds) {
                    (Some(facts), Some(bounds)) if facts.matches_bounds(&bounds) => {
                        facts.partials(&req, &live)
                    }
                    _ => vec![None; live.selected_count()],
                })
            })
            .await
        })
    }

    /// Batched variant of [`Self::eval_aggregate`] that evaluates multiple aggregate requests over
    /// `live_zones` in one call. Return one compact column per request, in request order.
    ///
    /// An owned resident snapshot evaluates the entire batch in one job. Otherwise
    /// the default delegates sequentially to [`Self::eval_aggregate`].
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
                out.push(self.eval_aggregate(req, live_zones, io).await?);
            }
            Ok(out)
        })
    }

    /// Charge a predicate only for its own physical dependencies. Sources
    /// with one indivisible table share the same cost for every binding.
    /// A resident result must include all possible continuations.
    fn zone_stat_cost_for(&self, _columns: &ColumnSelection) -> Option<EvidenceCost> {
        self.zone_stat_cost()
    }

    /// Cost to acquire statistics for this source. Resident stats require no I/O.
    fn zone_stat_cost(&self) -> Option<EvidenceCost> {
        Some(EvidenceCost::InMemory)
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

    /// Opt in to index lookups after file schema projection. Both cost and
    /// evaluation must resolve columns by name and type, never by request
    /// ordinal. The projection checks that referenced fields are unchanged
    /// and does not forward prepared indexes, statistics or cached proofs.
    fn supports_projected_index(&self) -> bool {
        false
    }

    /// Advertise a lookup only for predicates supported by this index. Statistics-only
    /// sources leave this absent so they never compete with a real acquisition.
    fn index_cost(&self, _predicate: &BoundExpression) -> Option<EvidenceCost> {
        None
    }

    /// Optional secondary-index lookup (`Bloom`, `Roaring` bitmap, `Tantivy` inverted index, etc.)
    /// scheduled alongside the filter data using the current backend profile.
    fn eval_index<'a>(
        &'a self,
        _conjunct: &'a BoundExpression,
        _row_range: Range<u64>,
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<IndexEvidence>> {
        Box::pin(async { Ok(IndexEvidence::Unknown) })
    }

    /// Prepares a reusable [`PreparedIndex`] for `conjunct` (including its pre-normalized
    /// [`crate::compile::EqSet`]), returning `Some((cost, prepared))` when an index applies.
    /// The cursor caches one result per source and conjunct. Concurrent misses
    /// may prepare independently, so callbacks must tolerate redundant calls.
    ///
    /// Returning `None` (the default) falls back to [`Self::index_cost`] + [`Self::eval_index`].
    fn prepare_index(
        &self,
        _conjunct: &crate::compile::CompiledConjunct,
    ) -> Option<(EvidenceCost, Box<dyn PreparedIndex>)> {
        None
    }
}
