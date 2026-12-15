//! Manifest column bounds: zero-I/O file pruning and whole-file aggregates.

use rustc_hash::FxHashMap;
use scandal::compile::{CompiledConjunct, EvidenceEvaluator, ZoneStats};
use scandal::format::ZoneAnswers;
use scandal::plan::{AggRequest, FieldId, FieldMaskOps, MetadataRequest, ValueBound, ZoneBounds};
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::arrays::ConstantArray;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::Buffer;
use vortex_error::VortexResult;

/// A data file's manifest column statistics (`lower_bounds`, `upper_bounds`,
/// `null_value_counts`), read as one zone spanning the whole file.
#[derive(Clone, Debug)]
pub(crate) struct ManifestBounds {
    /// Manifest `record_count`, before deletes.
    pub(super) row_count: u64,
    /// The table schema, a struct whose top-level fields the bounds are keyed by.
    pub(super) dtype: DType,
    pub(super) columns: FxHashMap<FieldId, ZoneStats>,
}

impl ManifestBounds {
    /// Whether any of `conjuncts` proves that no row of the file matches.
    pub(super) fn prunes(&self, conjuncts: &[CompiledConjunct], ctx: &mut ExecutionCtx) -> bool {
        if self.columns.is_empty() || self.row_count == 0 {
            return false;
        }
        let bounds = self.zone_bounds();
        Self::rejected(
            conjuncts,
            &bounds,
            |input, agg, dtype| self.bind(input, agg, dtype),
            ctx,
        )[0]
    }

    /// Evaluate each compiled proof once over all physical file ranges.
    pub(crate) fn rejected(
        conjuncts: &[CompiledConjunct],
        bounds: &ZoneBounds,
        mut bind: impl FnMut(
            &BoundExpression,
            &AggregateFnRef,
            &DType,
        ) -> VortexResult<Option<ArrayRef>>,
        ctx: &mut ExecutionCtx,
    ) -> Vec<bool> {
        let mut rejected = vec![false; bounds.len()];
        for proof in conjuncts.iter().filter_map(|c| c.falsify_proof.as_ref()) {
            if let Ok(mask) =
                EvidenceEvaluator::eval_compiled_proof_in_memory(proof, bounds, &mut bind, ctx)
                && mask.len() == rejected.len()
            {
                for (i, reject) in rejected.iter_mut().enumerate() {
                    *reject |= mask.value(i);
                }
            }
        }
        rejected
    }

    /// The manifest describes rows before deletion. Counts and extrema require intact rows.
    pub(super) fn exact_summary(&self, request: &AggRequest, has_deletes: bool) -> Option<Scalar> {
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

    /// The answers to `requests` as one zone covering the file, null where the manifest cannot
    /// answer; `None` when a request has no result type.
    pub(super) fn zone(
        &self,
        requests: &[MetadataRequest],
        has_deletes: bool,
    ) -> Option<ZoneAnswers> {
        let columns = requests
            .iter()
            .map(|request| {
                let dtype = request.return_dtype()?.as_nullable();
                let scalar = match request {
                    MetadataRequest::Exact(req) => self.exact_summary(req, has_deletes),
                    MetadataRequest::Bound(req) => self.value_bound(req),
                }
                .and_then(|answer| answer.cast(&dtype).ok())
                .unwrap_or_else(|| Scalar::null(dtype));
                Some(ConstantArray::new(scalar, 1).into_array())
            })
            .collect::<Option<Vec<_>>>()?;
        Some(ZoneAnswers {
            zone_row_counts: Buffer::from_iter([self.row_count]),
            columns,
            fine: false,
        })
    }

    pub(super) fn value_bound(&self, request: &ValueBound) -> Option<Scalar> {
        let field = self.column_index(&request.input)?;
        request.from_zone_stats(self.columns.get(&field)?, self.row_count)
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
        FieldMaskOps::physical_field(input, &self.dtype)
    }

    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: self.row_count.max(1),
            row_count: self.row_count,
        }
    }

    fn bind(
        &self,
        input: &BoundExpression,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
    ) -> VortexResult<Option<ArrayRef>> {
        let stats = self
            .column_index(input)
            .and_then(|col| self.columns.get(&col));
        match stats {
            Some(stats) => ZoneStats::bind_stat_array(
                &[Some(stats.clone())],
                &self.zone_bounds(),
                input.dtype(),
                agg,
                stat_dtype,
            ),
            None => Ok(None),
        }
    }
}
