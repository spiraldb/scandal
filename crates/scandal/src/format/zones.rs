//! Per-zone aggregates a format answers at plan time, as a zone table: one array per question,
//! one row per zone, so engine rules evaluate every zone at once.

use std::ops::Range;

use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use vortex_array::aggregate_fn::fns::is_sorted::IsSorted;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, ChunkedArray, ConstantArray, PrimitiveArray};
use vortex_array::builders::builder_with_capacity_in;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::{Buffer, BufferAllocatorRef};
use vortex_error::{VortexResult, vortex_bail};

use crate::compile::ZoneStats;
use crate::plan::{DynamicExprUpdates, IsSortedDescending, MetadataRequest};

/// Which zones a [`LazyNode::zone_aggregates`](crate::plan::LazyNode::zone_aggregates) answer
/// covers.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum ZoneGrain {
    /// The finest zones the format keeps statistics for, such as Parquet pages when every row
    /// group has a page index.
    Finest,
    /// The zones a plan reorders under [`ScanHints::zone_order`](super::ScanHints::zone_order).
    Reorderable,
}

/// A file's answers to per-zone aggregate requests over one column: a zone table with one row
/// per zone, zones in file order.
#[derive(Clone, Debug, Default)]
pub struct ZoneAnswers {
    /// Rows in each zone; together the zones cover the column's rows.
    pub zone_row_counts: Buffer<u64>,
    /// One array per request, in request order, each `zone_row_counts.len()` long and typed as the request's
    /// [`MetadataRequest::return_dtype`] made nullable (an all-null bool column for a request with no
    /// result over its input). A zone is null where metadata cannot prove its result.
    /// Exact aggregate results and inclusive bounds occupy distinct [`MetadataRequest`] slots.
    pub columns: Vec<ArrayRef>,
    /// The zones are finer than the format's default scan unit (Parquet pages rather than row
    /// groups), so an ordered scan relying on them must ask for
    /// [`OrderedScanRequirement::fine_zones`](super::OrderedScanRequirement::fine_zones).
    pub fine: bool,
}

impl ZoneAnswers {
    /// Whether this table has the requested shape and partitions a known physical extent.
    /// Zone starts are implicit prefix sums, so consuming exactly the extent with positive
    /// lengths establishes contiguous coverage. Check each source before concatenating.
    #[must_use]
    pub fn covers(&self, requests: &[MetadataRequest], physical_rows: u64) -> bool {
        if self.columns.len() != requests.len() {
            return false;
        }
        for (column, request) in self.columns.iter().zip(requests) {
            let dtype = match request.return_dtype() {
                Some(dtype) => dtype.as_nullable(),
                None => {
                    if !column.is_empty()
                        && !column.validity().is_ok_and(|v| v.definitely_all_null())
                    {
                        return false;
                    }
                    DType::Bool(Nullability::Nullable)
                }
            };
            if column.len() != self.zone_count() || column.dtype() != &dtype {
                return false;
            }
        }
        self.zone_row_counts
            .iter()
            .try_fold(physical_rows, |remaining, &rows| {
                if rows == 0 {
                    return None;
                }
                remaining.checked_sub(rows)
            })
            == Some(0)
    }

    /// Both tables have already been validated over the same extent.
    pub(crate) fn refines(&self, other: &Self) -> bool {
        if self.zone_count() <= other.zone_count() {
            return false;
        }
        let mut finer = self.row_ranges();
        other
            .row_ranges()
            .all(|coarse| finer.any(|zone| zone.end == coarse.end))
    }

    /// The number of zones.
    #[must_use]
    pub fn zone_count(&self) -> usize {
        self.zone_row_counts.len()
    }

    /// Each zone's row range within the column, in file order.
    pub fn row_ranges(&self) -> impl Iterator<Item = Range<u64>> + '_ {
        self.zone_row_counts.iter().scan(0_u64, |start, &rows| {
            let range = *start..start.saturating_add(rows);
            *start = range.end;
            Some(range)
        })
    }

    /// The answers of sources scanned one after another, as one table: their zones in order,
    /// fine if every part is. `None` for no parts.
    pub fn concat(parts: Vec<Self>) -> VortexResult<Option<Self>> {
        let Some(first) = parts.first() else {
            return Ok(None);
        };
        if let [_] = parts.as_slice() {
            return Ok(parts.into_iter().next());
        }
        let width = first.columns.len();
        if parts.iter().any(|part| part.columns.len() != width) {
            vortex_bail!("zone answers to concatenate answer different requests");
        }
        let fine = parts.iter().all(|part| part.fine);
        let zone_row_counts: Buffer<u64> = parts
            .iter()
            .flat_map(|part| part.zone_row_counts.iter().copied())
            .collect();
        let columns = (0..width)
            .map(|request| {
                let chunks: Vec<ArrayRef> = parts
                    .iter()
                    .map(|part| part.columns[request].clone())
                    .collect();
                let dtype = chunks[0].dtype().clone();
                Ok(ChunkedArray::try_new(chunks, dtype)?.into_array())
            })
            .collect::<VortexResult<_>>()?;
        Ok(Some(Self {
            zone_row_counts,
            columns,
            fine,
        }))
    }

    /// The answers to count request `request` (such as `NullCount`), `None` per unproven zone.
    /// A column that is not a count (a request with no result over its input) proves nothing.
    pub fn counts(&self, request: usize, ctx: &mut ExecutionCtx) -> VortexResult<Vec<Option<u64>>> {
        let column = self.column(request)?;
        if !matches!(column.dtype(), DType::Primitive(PType::U64, _)) {
            return Ok(vec![None; column.len()]);
        }
        let mask = column.validity()?.execute_mask(column.len(), ctx)?;
        let values = column.clone().execute::<PrimitiveArray>(ctx)?;
        Ok(values
            .as_slice::<u64>()
            .iter()
            .enumerate()
            .map(|(zone, &count)| mask.value(zone).then_some(count))
            .collect())
    }

    /// The answers to boolean request `request` (such as `IsSorted`), `None` per unproven zone.
    pub fn flags(&self, request: usize, ctx: &mut ExecutionCtx) -> VortexResult<Vec<Option<bool>>> {
        let column = self.column(request)?;
        if !matches!(column.dtype(), DType::Bool(_)) {
            return Ok(vec![None; column.len()]);
        }
        let mask = column.validity()?.execute_mask(column.len(), ctx)?;
        let bits = column.clone().execute::<BoolArray>(ctx)?.to_bit_buffer();
        Ok((0..column.len())
            .map(|zone| mask.value(zone).then(|| bits.value(zone)))
            .collect())
    }

    /// The answer column of request `request`.
    pub fn column(&self, request: usize) -> VortexResult<&ArrayRef> {
        match self.columns.get(request) {
            Some(column) if column.len() == self.zone_row_counts.len() => Ok(column),
            Some(column) => vortex_bail!(
                "zone answer {request} has {} rows for {} zones",
                column.len(),
                self.zone_row_counts.len()
            ),
            None => vortex_bail!("no zone answer for request {request}"),
        }
    }
}

/// Memoized [`ZoneAnswers`] of one file, keyed by the questions asked and their grain, so a
/// format answers each distinct question set once per cached file.
#[derive(Debug, Default)]
pub struct ZoneAnswerCache {
    answers: Mutex<FxHashMap<QuestionSet, Option<ZoneAnswers>>>,
}

/// The grain and per-request keys of one [`ZoneAnswerCache`] entry.
type QuestionSet = (ZoneGrain, Vec<MetadataRequest>);

impl ZoneAnswerCache {
    /// The cached answers to `requests` at `grain`, computing them with `answer` on first ask.
    /// Unanswerable question sets are cached too.
    pub fn get_or_answer(
        &self,
        requests: &[MetadataRequest],
        grain: ZoneGrain,
        answer: impl FnOnce() -> Option<ZoneAnswers>,
    ) -> Option<ZoneAnswers> {
        // Display strings conflate e.g. a literal field named "a.b" and
        // a child b of a. Dynamic snapshots belong to the request planner.
        if requests
            .iter()
            .any(|r| r.input().and_then(DynamicExprUpdates::new).is_some())
        {
            return None;
        }
        let key: QuestionSet = (grain, requests.to_vec());
        if let Some(hit) = self.answers.lock().get(&key) {
            return hit.clone();
        }
        // Computed outside the lock: racing askers may both answer, and the first one is kept.
        let answers = answer();
        self.answers.lock().entry(key).or_insert(answers).clone()
    }
}

/// One zone of one column as a format describes it, for formats that keep [`ZoneStats`].
#[derive(Clone, Debug)]
pub struct FileZone {
    /// Rows in the zone.
    pub row_count: u64,
    /// The column's bounds, null count and `NaN` count in the zone.
    pub stats: ZoneStats,
    /// Rows inside the zone are proven sorted on the column: `Some(false)` ascending,
    /// `Some(true)` descending, `None` unknown.
    pub sorted_descending: Option<bool>,
}

/// A column's zones in a file, as a format describes them.
#[derive(Clone, Debug, Default)]
pub struct FileZones {
    /// The zones, covering the file's rows in order.
    pub zones: Vec<FileZone>,
    /// See [`ZoneAnswers::fine`].
    pub fine: bool,
}

impl FileZones {
    /// Answers `requests` zone by zone; `dtype` is the column's type in the file.
    ///
    /// This builds the table one zone at a time from scalar statistics: fine for the handful of
    /// zones of a row-group-grained file, but formats with thousands of zones should build each
    /// column straight from their stored statistics instead.
    pub fn answer(&self, requests: &[MetadataRequest], dtype: &DType) -> VortexResult<ZoneAnswers> {
        let columns = requests
            .iter()
            .map(|request| {
                // An aggregate with no result over this input (such as `IsSorted` over a
                // timestamp) proves nothing: an all-null flag column.
                let Some(return_dtype) = request.return_dtype().map(|dt| dt.as_nullable()) else {
                    return Ok(ConstantArray::new(
                        Scalar::null(DType::Bool(Nullability::Nullable)),
                        self.zones.len(),
                    )
                    .into_array());
                };
                let mut builder = builder_with_capacity_in(
                    &return_dtype,
                    self.zones.len(),
                    BufferAllocatorRef::static_ref(),
                );
                for zone in &self.zones {
                    match zone.answer(request, dtype) {
                        Some(value) => builder.append_scalar(&value.cast(&return_dtype)?)?,
                        None => builder.append_null(),
                    }
                }
                Ok(builder.finish())
            })
            .collect::<VortexResult<_>>()?;
        Ok(ZoneAnswers {
            zone_row_counts: self.zones.iter().map(|zone| zone.row_count).collect(),
            columns,
            fine: self.fine,
        })
    }
}

impl FileZone {
    /// Answers `request` from this zone's statistics and proven order, `None` when they cannot
    /// prove it.
    #[must_use]
    pub fn answer(&self, request: &MetadataRequest, dtype: &DType) -> Option<Scalar> {
        // A declared or proven order says nothing about where nulls sit, while `IsSorted` places
        // them first and `IsSortedDescending` last: claim it only when no zone row mixes the two.
        let nulls_placed =
            matches!(self.stats.null_count, Some(nc) if nc == 0 || nc == self.row_count);
        let sorted = |descending: bool, strict: bool| {
            (!strict && nulls_placed && self.sorted_descending == Some(descending))
                .then(|| Scalar::from(true))
        };
        if let Some(opts) = request.as_opt::<IsSorted>() {
            return sorted(false, opts.strict);
        }
        if let Some(opts) = request.as_opt::<IsSortedDescending>() {
            return sorted(true, opts.strict);
        }
        let partial = request.metadata_partial(Some(&self.stats), self.row_count, Some(dtype))?;
        if partial
            .dtype()
            .eq_ignore_nullability(&request.return_dtype()?)
        {
            return Some(partial);
        }
        // Zone tables hold answers, not accumulator states such as SumV2's
        // struct. A failed finalization leaves just this cell unavailable.
        let MetadataRequest::Exact(req) = request else {
            return None;
        };
        let mut accumulator = req.func.accumulator(&req.input_dtype()).ok()?;
        accumulator.combine_partials(&partial).ok()?;
        accumulator.finish().ok()
    }
}
