//! Manifest column bounds: zero-I/O file pruning and whole-file aggregates.

use futures::future::BoxFuture;
use rustc_hash::FxHashMap;
use scandal::compile::{CompiledConjunct, EvidenceEvaluator, ZoneStats};
use scandal::format::ZoneAnswers;
use scandal::plan::{
    AggRequest, EvidenceSource, FieldId, FieldMaskOps, IoCx, ValueBound, ZoneBounds,
};
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::arrays::ConstantArray;
use vortex_array::dtype::{DType, Field};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::Buffer;
use vortex_error::VortexResult;

/// A data file's manifest column statistics (`lower_bounds`, `upper_bounds`,
/// `null_value_counts`), read as one zone spanning the whole file.
#[derive(Clone, Debug)]
pub(super) struct ManifestBounds {
    /// Manifest `record_count`, before deletes.
    pub(super) row_count: u64,
    /// The table schema, a struct whose top-level fields the bounds are keyed by.
    pub(super) dtype: DType,
    pub(super) columns: FxHashMap<FieldId, ZoneStats>,
}

impl ManifestBounds {
    /// Whether any of `conjuncts` proves that no row of the file matches.
    pub(super) fn prunes(&self, conjuncts: &[CompiledConjunct], io: &mut IoCx<'_>) -> bool {
        if self.columns.is_empty() || self.row_count == 0 {
            return false;
        }
        let bounds = self.zone_bounds();
        let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
        conjuncts.iter().any(|c| {
            c.falsify_proof.as_ref().is_some_and(|proof| {
                matches!(
                    EvidenceEvaluator::eval_compiled_proof_now(proof, self, &bounds, io, &mut ctx),
                    Some(Ok(mask)) if !mask.is_empty() && mask.value(0)
                )
            })
        })
    }

    /// Answers `request` from the manifest. With `has_deletes` only [`ValueBound`] is answered:
    /// the manifest describes the rows before deletion, so its counts and extrema are not exact.
    pub(super) fn summarize(&self, request: &AggRequest, has_deletes: bool) -> Option<Scalar> {
        if let Some(opts) = request.func.as_opt::<ValueBound>() {
            return self.value_bound(request, opts.upper);
        }
        if has_deletes {
            return None;
        }
        if request.is_row_count() {
            return request.try_satisfy_from_zone_stats(None, self.row_count, None);
        }
        let func = &request.func;
        if !(func.is::<Min>() || func.is::<Max>() || func.is::<NullCount>()) {
            return None;
        }
        let (stats, dtype) = self.column(request)?;
        request.try_satisfy_from_zone_stats(Some(stats), self.row_count, Some(dtype))
    }

    /// A bound on `request`'s column from the manifest's (possibly truncated) min or max.
    /// The answers to `requests` as one zone covering the file, null where the manifest cannot
    /// answer; `None` when a request has no result type.
    pub(super) fn zone(&self, requests: &[AggRequest], has_deletes: bool) -> Option<ZoneAnswers> {
        let columns = requests
            .iter()
            .map(|request| {
                let dtype = request.return_dtype()?.as_nullable();
                let scalar = self
                    .summarize(request, has_deletes)
                    .and_then(|answer| answer.cast(&dtype).ok())
                    .unwrap_or_else(|| Scalar::null(dtype));
                Some(ConstantArray::new(scalar, 1).into_array())
            })
            .collect::<Option<Vec<_>>>()?;
        Some(ZoneAnswers {
            rows: Buffer::from_iter([self.row_count]),
            columns,
            fine: false,
        })
    }

    fn value_bound(&self, request: &AggRequest, upper: bool) -> Option<Scalar> {
        let (stats, dtype) = self.column(request)?;
        let return_dtype = dtype.as_nullable();
        if stats.null_count == Some(self.row_count) {
            return Some(Scalar::null(return_dtype));
        }
        let bound = if upper { &stats.max } else { &stats.min };
        bound.as_ref()?.cast(&return_dtype).ok()
    }

    /// The statistics and table type of `request`'s column, when it aggregates a plain
    /// top-level column.
    fn column<'a>(&'a self, request: &'a AggRequest) -> Option<(&'a ZoneStats, &'a DType)> {
        let input = request.input.as_ref()?;
        let field = self.column_index(input)?;
        Some((self.columns.get(&field)?, input.dtype()))
    }

    /// The top-level column `input` reads, when it is a plain column reference.
    fn column_index(&self, input: &BoundExpression) -> Option<FieldId> {
        let path = FieldMaskOps::pure_field_path(input)?;
        match path.parts() {
            [Field::Name(name)] => self.dtype.as_struct_fields_opt()?.find(name).map(FieldId),
            [] if !self.dtype.is_struct() => Some(FieldId(0)),
            _ => None,
        }
    }
}

impl EvidenceSource for ManifestBounds {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            zone_len: self.row_count.max(1),
            row_count: self.row_count,
        }
    }

    fn bind_zone_stat<'a>(
        &'a self,
        input: &'a BoundExpression,
        agg: &'a AggregateFnRef,
        stat_dtype: &'a DType,
        _io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Option<ArrayRef>>> {
        let stats = self
            .column_index(input)
            .and_then(|col| self.columns.get(&col));
        let result = match stats {
            Some(stats) => ZoneStats::bind_stat_array(
                &[Some(stats.clone())],
                &self.zone_bounds(),
                input.dtype(),
                agg,
                stat_dtype,
            ),
            None => Ok(None),
        };
        Box::pin(async move { result })
    }
}
