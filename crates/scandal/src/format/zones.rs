//! Per-zone aggregates a format answers at plan time, for engine rules that reason about zone
//! order (sort elimination, top-k zone reordering).

use vortex_array::aggregate_fn::fns::is_sorted::IsSorted;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;

use crate::compile::ZoneStats;
use crate::plan::{AggRequest, FieldId, IsSortedDescending, UpperBound, ValueBound};

/// Which zones a [`FileMetadata::zone_aggregates`](super::FileMetadata::zone_aggregates) answer
/// covers.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum ZoneGrain {
    /// The finest zones the format keeps statistics for, such as Parquet pages when every row
    /// group has a page index.
    Finest,
    /// The zones a plan reorders under [`ScanHints::zone_order`](super::ScanHints::zone_order).
    Reorderable,
}

/// A file's answers to per-zone aggregate requests over one column, zones in file order.
#[derive(Clone, Debug, Default)]
pub struct ZoneAnswers {
    /// One entry per zone, covering the file's rows in order.
    pub zones: Vec<ZoneAnswer>,
    /// The zones are finer than the format's default scan unit (Parquet pages rather than row
    /// groups), so an ordered scan relying on them must ask for
    /// [`OrderedScanHint::fine_zones`](super::OrderedScanHint::fine_zones).
    pub fine: bool,
}

/// One zone's answers.
#[derive(Clone, Debug)]
pub struct ZoneAnswer {
    /// Rows in the zone.
    pub rows: u64,
    /// The result of each request, in request order; `None` where metadata cannot prove it.
    /// Exact for every aggregate except bounds such as [`ValueBound`], which need only hold.
    pub values: Vec<Option<Scalar>>,
}

/// One zone of one column as a format describes it, for formats that keep [`ZoneStats`].
#[derive(Clone, Debug)]
pub struct FileZone {
    /// Rows in the zone.
    pub rows: u64,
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
    #[must_use]
    pub fn answer(&self, requests: &[AggRequest], dtype: &DType) -> ZoneAnswers {
        ZoneAnswers {
            zones: self
                .zones
                .iter()
                .map(|zone| zone.answer(requests, dtype))
                .collect(),
            fine: self.fine,
        }
    }
}

impl FileZone {
    /// Answers `requests` from this zone's statistics and proven order.
    #[must_use]
    pub fn answer(&self, requests: &[AggRequest], dtype: &DType) -> ZoneAnswer {
        ZoneAnswer {
            rows: self.rows,
            values: requests
                .iter()
                .map(|request| self.answer_one(request, dtype))
                .collect(),
        }
    }

    fn answer_one(&self, request: &AggRequest, dtype: &DType) -> Option<Scalar> {
        // A declared or proven order says nothing about where nulls sit, while `IsSorted` places
        // them first and `IsSortedDescending` last: claim it only when no zone row mixes the two.
        let nulls_placed = matches!(self.stats.null_count, Some(nc) if nc == 0 || nc == self.rows);
        let sorted = |descending: bool, strict: bool| {
            (!strict && nulls_placed && self.sorted_descending == Some(descending))
                .then(|| Scalar::from(true))
        };
        if let Some(opts) = request.func.as_opt::<IsSorted>() {
            return sorted(false, opts.strict);
        }
        if let Some(opts) = request.func.as_opt::<IsSortedDescending>() {
            return sorted(true, opts.strict);
        }
        if let Some(opts) = request.func.as_opt::<ValueBound>() {
            // Bounds need not be exact: the stats are already sanitized (`NaN` dropped, float
            // zeros widened), so whatever bound survives is valid.
            return if opts.upper {
                // Not the raw `max`: an unincremented truncated string max is no upper bound.
                self.stats.upper_bound().map(UpperBound::into_scalar)
            } else {
                self.stats.min.clone()
            };
        }
        request.try_satisfy_from_zone_stats(Some(&self.stats), self.rows, Some(dtype))
    }
}

impl AggRequest {
    /// The top-level column every request in `requests` aggregates, or `None` when they differ,
    /// any is not a plain column reference, or there are none.
    #[must_use]
    pub fn shared_top_field(requests: &[Self]) -> Option<FieldId> {
        let (first, rest) = requests.split_first()?;
        let col = first.top_field_id()?;
        rest.iter()
            .all(|r| r.top_field_id() == Some(col))
            .then_some(col)
    }
}
