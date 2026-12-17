//! Single-zone evidence from Vortex footer statistics.

use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_array::aggregate_fn::fns::sum::Sum;
use vortex_array::aggregate_fn::{AggregateFnRef, AggregateFnSatisfaction};
use vortex_array::arrays::ConstantArray;
use vortex_array::dtype::{DType, FieldPath};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::stats::{Precision, Stat};
use vortex_array::{ArrayRef, IntoArray};
use vortex_error::VortexResult;
use vortex_file::FileStatistics;
use vortex_layout::layouts::file_stats::AggregateStats;

use scandal::compile::ZoneStats;
use scandal::compile::evidence::ZoneFacts;
use scandal::plan::{
    AggRequest, BoundFieldExt, Field, IntegerSum, IoContext, MetadataRequest, ResidentAggregates,
    ZoneBounds, ZoneSelection, ZoneSource, ZoneStatRequest,
};

use crate::stats::extract::zone_stats_from_aggregate_stats;

/// File-level [`ZoneSource`] wrapping a Vortex root `Plan` with `Footer::statistics()`.
///
/// Answers 0-I/O pushdown aggregates (`COUNT(*)`, `COUNT(col)`, `MIN`, `MAX`, `SUM`, `NULL_COUNT`,
/// and any custom `AggregateFnVTable` recorded in `FileStatistics`) and file-level pruning proofs
/// directly from the deserialized Vortex `Footer` in **0 data GETs** (`R8`).
#[derive(Debug, Clone)]
pub struct VortexFileZoneSource {
    row_count: u64,
    file_stats: Option<Arc<FileStatistics>>,
    dtype: DType,
}

impl VortexFileZoneSource {
    /// Creates a new `VortexFileZoneSource` from footer row count, optional `FileStatistics`, and root `DType`.
    #[must_use]
    pub const fn new(
        row_count: u64,
        file_stats: Option<Arc<FileStatistics>>,
        dtype: DType,
    ) -> Self {
        Self {
            row_count,
            file_stats,
            dtype,
        }
    }

    /// Returns the root `DType` of this file.
    #[must_use]
    pub const fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn lookup_path_stats(&self, path: &FieldPath) -> Option<(&AggregateStats, &DType)> {
        Self::path_stats(self.file_stats.as_deref()?, &self.dtype, path)
    }

    pub(crate) fn path_stats<'a>(
        file_stats: &'a FileStatistics,
        root: &DType,
        path: &FieldPath,
    ) -> Option<(&'a AggregateStats, &'a DType)> {
        // A non-null child of a nullable struct still has logical nulls.
        // File statistics on its physical values cannot describe that mapping.
        let mut current = root.clone();
        for part in path.parts() {
            if current.is_nullable() {
                return None;
            }
            let Field::Name(name) = part else { return None };
            let fields = current.as_struct_fields_opt()?;
            current = fields.field_by_index(fields.find(name)?)?;
        }
        let (stats, dtype) = file_stats.get_by_path(path)?;
        (dtype == &current).then_some((stats, dtype))
    }

    /// The same sanitized physical column is used for pruning, ranking and
    /// exact aggregate fallback. A non-nullable column needs no stored count.
    pub(crate) fn physical_column_stats(
        stats: &AggregateStats,
        dtype: &DType,
    ) -> Option<ZoneStats> {
        let mut facts = zone_stats_from_aggregate_stats(stats, dtype)?;
        if !dtype.is_nullable() {
            facts.null_count = Some(0);
        }
        Some(facts)
    }

    fn satisfy_from_file_stats(&self, req: &AggRequest) -> Option<Scalar> {
        Self::footer_partial(self.row_count, self.file_stats.as_deref(), &self.dtype, req)
    }

    /// Borrow footer metadata for both lazy summaries and indexed file folds.
    pub(crate) fn footer_partial(
        rows: u64,
        file_stats: Option<&FileStatistics>,
        root: &DType,
        req: &AggRequest,
    ) -> Option<Scalar> {
        if req.is_row_count() {
            return req.try_satisfy_from_zone_stats(None, rows, None);
        }
        let path = req.pure_field_path()?;
        let (agg_stats, col_dtype) = Self::path_stats(file_stats?, root, &path)?;

        if req.input()?.dtype() != col_dtype {
            return None;
        }
        let state_dtype = req.partial_dtype()?;

        // 1. Direct `can_satisfy` over recorded `AggregateStat` entries (built-ins + custom `AggregateFnVTable`s!).
        for stat in agg_stats.iter() {
            if stat.aggregate_fn().can_satisfy(req.func()) != AggregateFnSatisfaction::Exact {
                continue;
            }
            let state = match stat.partial() {
                Some(partial) => partial,
                None if req.func().return_dtype(col_dtype).as_ref() == Some(&state_dtype) => {
                    let Precision::Exact(value) = stat.value() else {
                        continue;
                    };
                    value
                }
                None => continue,
            };
            if state.dtype().eq_ignore_nullability(&state_dtype)
                && !(req.func().is::<Sum>() && state.is_null())
            {
                return state.cast(&state_dtype).ok();
            }
        }

        let z_stats = Self::physical_column_stats(agg_stats, col_dtype);

        if let Some(opts) = req.stored_sum_options() {
            let count = z_stats.as_ref().and_then(|zs| zs.null_count);
            let has_values = count.is_some_and(|n| n < rows)
                || (count.is_none()
                    && req.func().is::<IntegerSum>()
                    && rows > 0
                    && Stat::Min.aggregate_fn().is_some_and(|min| {
                        matches!(agg_stats.get(&min), Precision::Exact(s)
                            if !s.is_null() && s.dtype().eq_ignore_nullability(col_dtype))
                    }));
            for stat in agg_stats.iter() {
                // NaN handling cannot distinguish sums of integers.
                if stat
                    .aggregate_fn()
                    .as_opt::<Sum>()
                    .is_some_and(|stored| *stored == opts || req.func().is::<IntegerSum>())
                    && let Precision::Exact(val) = stat.value()
                    && count.is_none_or(|n| n < rows)
                    && let Some(partial) = req.partial_from_stored_sum(val, has_values)
                {
                    return Some(partial);
                }
            }
        }

        req.try_satisfy_from_zone_stats(z_stats.as_ref(), rows, Some(col_dtype))
    }
    /// Synchronously evaluates a file-level aggregate from cached `FileStatistics` (0 I/O).
    #[must_use]
    pub fn eval_aggregate_sync(&self, req: &AggRequest) -> Option<Scalar> {
        self.satisfy_from_file_stats(req)
    }

    /// Synchronously binds a 1-zone file-level stat array from cached `FileStatistics` (0 I/O).
    pub fn bind_zone_stat_sync(
        &self,
        input: &BoundExpression,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
    ) -> VortexResult<Option<ArrayRef>> {
        if self.row_count == 0 {
            return Ok(None);
        }
        let Some(path) = input.pure_field_path() else {
            return Ok(None);
        };
        let Some((agg_stats, col_dtype)) = self.lookup_path_stats(&path) else {
            return Ok(None);
        };
        if input.dtype() != col_dtype {
            return Ok(None);
        }
        let bounds = self.zone_bounds();
        let zs = Self::physical_column_stats(agg_stats, col_dtype);
        if let Some(arr) = ZoneStats::bind_stat_array(&[zs], &bounds, col_dtype, agg, stat_dtype)? {
            return Ok(Some(arr));
        }

        if let Precision::Exact(val) = agg_stats.get(agg)
            && !val.is_null()
        {
            let target_dt = stat_dtype.as_nullable();
            let nullable = val.into_nullable();
            let aligned = if nullable.dtype() == &target_dt {
                nullable
            } else {
                nullable.cast(&target_dt)?
            };
            return Ok(Some(ConstantArray::new(aligned, 1).into_array()));
        }
        Ok(None)
    }
}

impl ZoneSource for VortexFileZoneSource {
    fn zone_ranking_hints(
        &self,
        req: &MetadataRequest,
        zones: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        self.resident_zone_facts(req.input())
            .ok()??
            .zone_ranking_hints(req, &self.zone_bounds(), zones)
    }

    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: self.row_count.max(1),
            row_count: self.row_count,
        }
    }

    fn resident_zone_facts(
        &self,
        input: Option<&BoundExpression>,
    ) -> VortexResult<Option<Arc<ZoneFacts>>> {
        let Some(input) = input else {
            return Ok(Some(Arc::new(ZoneFacts::rows(self.zone_bounds()))));
        };
        let Some(path) = input.pure_field_path() else {
            return Ok(None);
        };
        if self.row_count == 0
            || path.parts().len() > 1
            || (!path.parts().is_empty() && self.dtype.is_nullable())
        {
            return Ok(None);
        }
        let Some((stats, dtype)) = self.lookup_path_stats(&path) else {
            return Ok(None);
        };
        if input.dtype() != dtype {
            return Ok(None);
        }
        let zones = vec![Self::physical_column_stats(stats, dtype)];
        Ok(Some(Arc::new(ZoneFacts::column(
            self.zone_bounds(),
            input.clone(),
            zones,
        )?)))
    }

    fn bind_zone_stat<'a>(
        &'a self,
        input: &'a BoundExpression,
        agg: &'a AggregateFnRef,
        stat_dtype: &'a DType,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Option<ArrayRef>>> {
        if Stat::from_aggregate_fn(agg).is_some() {
            return Box::pin(std::future::ready(
                self.bind_zone_stat_sync(input, agg, stat_dtype),
            ));
        }
        let source = self.clone();
        let input = input.clone();
        let agg = agg.clone();
        let dtype = stat_dtype.clone();
        Box::pin(io.compute(move |_| source.bind_zone_stat_sync(&input, &agg, &dtype)))
    }

    fn bind_zone_stats<'a>(
        &'a self,
        requests: &'a [ZoneStatRequest<'a>],
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<ArrayRef>>>> {
        if requests
            .iter()
            .all(|r| Stat::from_aggregate_fn(r.agg).is_some())
        {
            return Box::pin(std::future::ready(
                requests
                    .iter()
                    .map(|r| self.bind_zone_stat_sync(r.input, r.agg, r.stat_dtype))
                    .collect(),
            ));
        }
        let source = self.clone();
        let slots: Vec<_> = requests
            .iter()
            .map(|req| (req.input.clone(), req.agg.clone(), req.stat_dtype.clone()))
            .collect();
        Box::pin(io.compute(move |_| {
            slots
                .iter()
                .map(|(input, agg, dtype)| source.bind_zone_stat_sync(input, agg, dtype))
                .collect()
        }))
    }

    fn resident_aggregates(
        self: Arc<Self>,
        requests: &[AggRequest],
        live: &ZoneSelection,
    ) -> Option<ResidentAggregates> {
        let requests = requests.to_vec();
        let live = live.clone();
        Some(Box::new(move |_| {
            Ok(requests
                .iter()
                .map(|req| self.partials(req, &live))
                .collect())
        }))
    }

    fn eval_aggregate<'a>(
        &'a self,
        req: &'a AggRequest,
        live: &'a ZoneSelection,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<Scalar>>>> {
        let source = self.clone();
        let req = req.clone();
        let live = live.clone();
        Box::pin(io.compute(move |_| Ok(source.partials(&req, &live))))
    }
}

impl VortexFileZoneSource {
    fn partials(&self, req: &AggRequest, live: &ZoneSelection) -> Vec<Option<Scalar>> {
        if live.zone_count() != self.zone_bounds().len() {
            return vec![None; live.selected_count()];
        }
        live.ordinals()
            .map(|_| self.satisfy_from_file_stats(req))
            .collect()
    }
}
