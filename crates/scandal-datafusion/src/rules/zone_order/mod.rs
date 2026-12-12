//! Column-wise zone analysis for the zone-order rules: each file's zone table (one row per zone)
//! is read as count, flag and typed bound columns, so proving a table's global order or a top-k's
//! zone separation is a few passes over native slices rather than a scalar per zone.

mod bounds;
#[cfg(test)]
mod tests;

use std::cmp::Ordering;

use arrow_schema::SortOptions;
use scandal::compile::EvidenceEvaluator;
use scandal::format::{ZoneAnswers, ZoneGrain};
use scandal::plan::Plan;
use scandal::plan::{AggRequest, FieldId, IsSortedDescending};
use vortex_array::aggregate_fn::fns::is_sorted::{IsSorted, IsSortedOptions};
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::nan_count::NanCount;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::aggregate_fn::{AggregateFnVTableExt as _, EmptyOptions, NumericalAggregateOpts};
use vortex_array::dtype::DType;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_buffer::{BitBuffer, Buffer};
use vortex_error::VortexResult;

use self::bounds::{BoundScan, Relation, Side, ZoneBounds, zone_bounds};
use crate::expr::DynamicValue;

/// The per-zone aggregates the zone-order rules ask a file about one column, by index.
struct ZoneQuestions;

impl ZoneQuestions {
    const MIN: usize = 0;
    const MAX: usize = 1;
    const NULLS: usize = 2;
    const NANS: usize = 3;
    const ASCENDING: usize = 4;
    const DESCENDING: usize = 5;

    fn requests(dtype: &DType, col: FieldId) -> Option<Vec<AggRequest>> {
        let sorted = IsSortedOptions { strict: false };
        [
            Min.bind(NumericalAggregateOpts::default()),
            Max.bind(NumericalAggregateOpts::default()),
            NullCount.bind(EmptyOptions),
            NanCount.bind(EmptyOptions),
            IsSorted.bind(sorted.clone()),
            IsSortedDescending.bind(sorted),
        ]
        .into_iter()
        .map(|func| AggRequest::top_field(dtype, col, func).ok())
        .collect()
    }
}

/// Every cached file's zones of one column, in file and zone order.
pub(crate) struct TableZones {
    files: Vec<FileZones>,
    /// Every file's zones are finer than its format's default scan unit.
    fine: bool,
}

/// One file's fully described zones of a column.
struct FileZones {
    rows: Buffer<u64>,
    /// Proven null count per zone.
    nulls: Vec<u64>,
    /// Zones holding a value (`nulls != rows`), each with exact `min` and `max`.
    value: BitBuffer,
    /// Zones whose rows are proven sorted ascending / descending.
    ascending: BitBuffer,
    descending: BitBuffer,
    /// The typed bounds; `None` only when no zone holds a value.
    bounds: Option<Box<dyn ZoneBounds>>,
}

impl TableZones {
    /// The table plan `table`'s zones of column `col` at `grain`, as its nodes answer them in
    /// row order. `None` unless every zone is fully described: a proven null count (or a
    /// non-nullable column), a proven-zero `NaN` count for floats, and exact comparable bounds
    /// wherever it holds a value.
    pub(crate) fn read(
        table: &Plan,
        col: FieldId,
        grain: ZoneGrain,
        is_nullable: bool,
        is_float: bool,
    ) -> Option<Self> {
        let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
        let requests = ZoneQuestions::requests(table.dtype(), col)?;
        let answers = table.zone_aggregates(&requests, grain)?;
        let zones = FileZones::read(&answers, is_nullable, is_float, &mut ctx).ok()??;
        Some(Self {
            files: vec![zones],
            fine: answers.fine,
        })
    }

    /// Every file's zones are finer than its format's default scan unit.
    pub(crate) fn fine(&self) -> bool {
        self.fine
    }

    /// Physical sizes in the order certified by the proof. Keep them only
    /// when the consumer must inspect whole zones.
    pub(crate) fn segment_rows(&self) -> std::sync::Arc<[u64]> {
        self.files
            .iter()
            .flat_map(|f| f.rows.iter().copied())
            .collect()
    }

    pub(crate) fn zone_count(&self) -> usize {
        self.files.iter().map(|f| f.rows.len()).sum()
    }

    /// The facts sort elimination checks, with every zone's rows taken as sorted in
    /// `declared_descending` order when the table declares one.
    pub(crate) fn order(&self, declared_descending: Option<bool>) -> ZoneOrder {
        ZoneOrder::new(&self.files, declared_descending)
    }

    /// Whether best-first top-k zone reordering prunes enough: see
    /// [`has_beneficial_topk_zone_separation`](super::sort_elim::has_beneficial_topk_zone_separation).
    pub(crate) fn topk_separation(&self, options: SortOptions) -> bool {
        let zones = self.zone_count();
        if zones <= 1 {
            // A single zone has no tail zones to prune; keep multi-partition scan parallelism.
            return false;
        }
        let zone_rows = || {
            self.files
                .iter()
                .flat_map(|f| f.rows.iter().zip(&f.nulls).map(|(&r, &n)| (r, n)))
        };
        if options.nulls_first {
            let null_bearing = zone_rows().filter(|&(_, nulls)| nulls > 0).count();
            if null_bearing > 0 && (zones - null_bearing) * 4 >= zones {
                return true;
            }
        } else {
            let all_null = zone_rows()
                .filter(|&(rows, nulls)| rows > 0 && nulls == rows)
                .count();
            if all_null < zones && all_null * 4 >= zones {
                return true;
            }
        }
        let value_zones: usize = self.files.iter().map(|f| f.value.true_count()).sum();
        if value_zones <= 1 {
            return false;
        }
        // Order zones best-first (by `min` ascending, or `max` descending) and take the better of
        // the first two zones' far bounds as the pivot the top-k's threshold reaches.
        let (key, far, best) = if options.descending {
            (Side::Max, Side::Min, Ordering::Greater)
        } else {
            (Side::Min, Side::Max, Ordering::Less)
        };
        let mut top: [Option<(DynamicValue, DynamicValue)>; 2] = [None, None];
        for file in &self.files {
            let Some(bounds) = &file.bounds else {
                continue;
            };
            for zone in bounds
                .best_two(key, &file.value, best)
                .into_iter()
                .flatten()
            {
                let candidate = (bounds.dynamic(key, zone), bounds.dynamic(far, zone));
                let beats = |slot: &Option<(DynamicValue, DynamicValue)>| {
                    slot.as_ref()
                        .is_none_or(|(k, _)| candidate.0.partial_cmp_value(k) == Some(best))
                };
                if beats(&top[0]) {
                    top = [Some(candidate), top[0].take()];
                } else if beats(&top[1]) {
                    top[1] = Some(candidate);
                }
            }
        }
        let [Some((_, first_far)), Some((_, second_far))] = top else {
            return false;
        };
        // The pivot is the tighter far bound: the smaller `max` ascending, the larger `min`
        // descending.
        let pivot = if second_far.partial_cmp_value(&first_far) == Some(best) {
            second_far
        } else {
            first_far
        };
        let prunable: usize = self
            .files
            .iter()
            .filter_map(|file| {
                let bounds = file.bounds.as_ref()?;
                Some(bounds.count(key, &file.value, &pivot, best.reverse()))
            })
            .sum();
        prunable > 0 && prunable * 4 >= value_zones
    }
}

impl FileZones {
    /// One file's zone answers, `None` unless every zone is fully described.
    fn read(
        answers: &ZoneAnswers,
        is_nullable: bool,
        is_float: bool,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<Self>> {
        let rows = answers.rows.clone();
        let zones = rows.len();
        let counts = answers.counts(ZoneQuestions::NULLS, ctx)?;
        let mut nulls = Vec::with_capacity(zones);
        for (zone, count) in counts.into_iter().enumerate() {
            match count {
                Some(nc) if nc <= rows[zone] => nulls.push(nc),
                None if !is_nullable => nulls.push(0),
                _ => return Ok(None),
            }
        }
        if is_float
            && answers
                .counts(ZoneQuestions::NANS, ctx)?
                .iter()
                .any(|&nans| nans != Some(0))
        {
            return Ok(None);
        }
        let value = BitBuffer::collect_bool(zones, |z| nulls[z] != rows[z]);
        let (min, max) = (
            answers.column(ZoneQuestions::MIN)?,
            answers.column(ZoneQuestions::MAX)?,
        );
        let exact = &valid(min, ctx)? & &valid(max, ctx)?;
        if (&value & &exact).true_count() != value.true_count() {
            return Ok(None);
        }
        let bounds = zone_bounds(min, max, ctx)?;
        if bounds.is_none() && value.true_count() > 0 {
            return Ok(None);
        }
        Ok(Some(Self {
            rows,
            nulls,
            value,
            ascending: proven(answers, ZoneQuestions::ASCENDING, ctx)?,
            descending: proven(answers, ZoneQuestions::DESCENDING, ctx)?,
            bounds,
        }))
    }

    fn zones(&self) -> usize {
        self.rows.len()
    }
}

/// Each row of `column` is non-null.
fn valid(column: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<BitBuffer> {
    let mask = column.validity()?.execute_mask(column.len(), ctx)?;
    Ok(BitBuffer::collect_bool(column.len(), |i| mask.value(i)))
}

/// Each zone whose flag answer `request` is proven true.
fn proven(
    answers: &ZoneAnswers,
    request: usize,
    ctx: &mut ExecutionCtx,
) -> VortexResult<BitBuffer> {
    let flags = answers.flags(request, ctx)?;
    Ok(BitBuffer::collect_bool(flags.len(), |z| {
        flags[z] == Some(true)
    }))
}

/// A table's zone facts, as sort elimination checks them: whether every zone is sorted or
/// constant, where the all-null zones sit, and how adjacent value zones' bounds relate.
pub(crate) struct ZoneOrder {
    /// Every zone is proven sorted ascending / descending.
    pub(crate) all_ascending: bool,
    pub(crate) all_descending: bool,
    /// Every zone holds at most one row, only nulls, or one repeated non-null value.
    pub(crate) all_constant: bool,
    /// Some zone holds more than one row and two different values.
    any_non_constant: bool,
    /// Some value zone has `min <= 0 <= max` in a float column.
    pub(crate) straddles_zero: bool,
    pub(crate) zero_endpoint: bool,
    /// The largest zone's rows.
    pub(crate) max_rows: u64,
    /// Some zone mixes nulls and values.
    mixed: bool,
    /// Runs of all-null (`true`) and value (`false`) zones, in zone order, adjacent runs merged.
    runs: Vec<bool>,
    /// Some value zone's `min` is not `<=` its `max`.
    inverted: bool,
    /// Across consecutive value zones of the whole table: `max` vs the next `min`, and `min` vs
    /// the next `max`.
    max_to_next_min: Relation,
    min_to_next_max: Relation,
}

impl ZoneOrder {
    fn new(files: &[FileZones], declared_descending: Option<bool>) -> Self {
        let mut order = Self {
            all_ascending: true,
            all_descending: true,
            all_constant: true,
            any_non_constant: false,
            straddles_zero: false,
            zero_endpoint: false,
            max_rows: 0,
            mixed: false,
            runs: Vec::new(),
            inverted: false,
            max_to_next_min: Relation::Strict,
            min_to_next_max: Relation::Strict,
        };
        // The last value zone so far, as `(min, max)`, for seams between files.
        let mut last: Option<(DynamicValue, DynamicValue)> = None;
        for file in files {
            let zones = file.zones();
            match declared_descending {
                Some(descending) if zones > 0 => {
                    order.all_ascending &= !descending;
                    order.all_descending &= descending;
                }
                Some(_) => {}
                None => {
                    order.all_ascending &= file.ascending.true_count() == zones;
                    order.all_descending &=
                        (0..zones).all(|z| !file.ascending.value(z) && file.descending.value(z));
                }
            }
            let scan = match &file.bounds {
                Some(bounds) => bounds.scan(&file.value),
                None => BoundScan::default(),
            };
            for z in 0..zones {
                let (rows, nulls, value) = (file.rows[z], file.nulls[z], file.value.value(z));
                let constant = scan.constant.get(z).copied().unwrap_or(false);
                order.all_constant &= rows <= 1 || !value || (nulls == 0 && constant);
                order.any_non_constant |= rows > 1 && value && !constant;
                order.max_rows = order.max_rows.max(rows);
                order.mixed |= value && nulls > 0;
                // Two adjacent null zones tie on the primary key in either
                // direction. Sorting each zone cannot establish secondary order.
                if !value && order.runs.last() == Some(&true) {
                    order.max_to_next_min = order.max_to_next_min.max(Relation::Ties);
                    order.min_to_next_max = order.min_to_next_max.max(Relation::Ties);
                }
                if order.runs.last() != Some(&!value) {
                    order.runs.push(!value);
                }
            }
            order.straddles_zero |= scan.straddles_zero;
            order.zero_endpoint |= scan.zero_endpoint;
            order.inverted |= scan.inverted;
            order.max_to_next_min = order.max_to_next_min.max(scan.max_to_next_min);
            order.min_to_next_max = order.min_to_next_max.max(scan.min_to_next_max);
            let Some(bounds) = &file.bounds else {
                continue;
            };
            let mut value_zones = file.value.set_indices();
            let (Some(first), Some(end)) = (value_zones.next(), file.value.set_indices().last())
            else {
                continue;
            };
            if let Some((prev_min, prev_max)) = &last {
                let (min, max) = (
                    bounds.dynamic(Side::Min, first),
                    bounds.dynamic(Side::Max, first),
                );
                order.max_to_next_min = order.max_to_next_min.max(Relation::of(
                    prev_max.partial_cmp_value(&min),
                    Ordering::Less,
                ));
                order.min_to_next_max = order.min_to_next_max.max(Relation::of(
                    prev_min.partial_cmp_value(&max),
                    Ordering::Greater,
                ));
            }
            last = Some((
                bounds.dynamic(Side::Min, end),
                bounds.dynamic(Side::Max, end),
            ));
        }
        order
    }

    /// Whether emitting the zones in order (or `reverse` order) yields rows sorted by
    /// `want_opts`: proven intra-zone order doesn't contradict it, all-null zones sit only where
    /// nulls sort, no zone mixes nulls and values, and adjacent value zones' bounds never overlap
    /// (or only touch, when `allow_boundary_tie`).
    pub(crate) fn check_sequence(
        &self,
        reverse: bool,
        want_opts: SortOptions,
        allow_boundary_tie: bool,
        all_intra_asc: bool,
        all_intra_desc: bool,
    ) -> bool {
        // Proven intra-zone order must not contradict the emitted order on non-constant zones.
        let emitted_descending = want_opts.descending != reverse;
        if self.any_non_constant
            && ((emitted_descending && all_intra_asc) || (!emitted_descending && all_intra_desc))
        {
            return false;
        }
        if self.mixed || self.inverted {
            return false;
        }
        // All-null zones must lead the emitted order under `NULLS FIRST` and trail it otherwise.
        let nulls_lead = want_opts.nulls_first != reverse;
        let nulls_placed = match self.runs.as_slice() {
            [] | [_] => true,
            [first, second] => *first == nulls_lead && *second != nulls_lead,
            _ => false,
        };
        if !nulls_placed {
            return false;
        }
        // Sorting ascending pairs each emitted zone's `max` with the next emitted zone's `min`; in
        // file order that is `max -> next min` going forward, and `min -> next max` in reverse.
        let relation = if want_opts.descending == reverse {
            self.max_to_next_min
        } else {
            self.min_to_next_max
        };
        match relation {
            Relation::Strict => true,
            Relation::Ties => allow_boundary_tie,
            Relation::Violated => false,
        }
    }
}
