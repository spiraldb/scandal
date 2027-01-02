//! Bind physical accumulator slots once. The host still receives the original
//! partial schema, with shared columns borrowed by ordinal at delivery.
use rustc_hash::FxHashMap;
use vortex_array::aggregate_fn::fns::count::Count;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{Struct, StructArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, FieldNames, Nullability, StructFields};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_error::{VortexResult, vortex_err};

use crate::plan::AggRequest;
use scandal_vortex_kernels::group_by::group_by_field_names;

enum State {
    Column(usize),
    Pair(FieldNames, [usize; 2]),
}

pub(crate) struct StateLayout {
    pub(crate) dtype: DType,
    columns: Vec<State>,
}

impl StateLayout {
    #[expect(
        clippy::mutable_key_type,
        reason = "session caches do not change bound expression equality"
    )]
    pub(crate) fn bind(
        keys: &[BoundExpression],
        requests: &mut Vec<AggRequest>,
    ) -> VortexResult<Self> {
        let n = keys.len();
        let mut slots = FxHashMap::default();
        let mut columns: Vec<_> = (0..n).map(State::Column).collect();
        let mut types: Vec<_> = keys.iter().map(|key| key.dtype().clone()).collect();
        let logical = std::mem::take(requests);
        let mut intern = |mut req: AggRequest| {
            if let Some(opts) = req.func().as_opt::<Count>()
                && (req.top_field_ordinal().is_some()
                    || req.input().is_some_and(|e| e.is::<Literal>()))
                && !req.input_dtype().is_nullable()
                && !(opts.skip_nans && req.input_dtype().is_float())
            {
                req = AggRequest::row_count();
            }
            *slots.entry(req.clone()).or_insert_with(|| {
                let index = n + requests.len();
                requests.push(req);
                index
            })
        };
        for req in logical {
            let dtype = req
                .partial_dtype()
                .ok_or_else(|| vortex_err!("aggregate has no partial state"))?;
            let state = if let DType::Struct(fields, Nullability::NonNullable) = &dtype
                && fields.nfields() == 2
                && let Some(children) = req.components()
                && fields
                    .fields()
                    .map(Some)
                    .eq(children.iter().map(AggRequest::partial_dtype))
            {
                State::Pair(fields.names().clone(), children.map(&mut intern))
            } else {
                State::Column(intern(req))
            };
            types.push(dtype);
            columns.push(state);
        }
        if columns
            .iter()
            .enumerate()
            .all(|(i, state)| matches!(state, State::Column(j) if i == *j))
        {
            columns.clear();
        }
        let names = group_by_field_names(n, types.len() - n);
        Ok(Self {
            dtype: DType::Struct(StructFields::new(names, types), Nullability::NonNullable),
            columns,
        })
    }

    pub(crate) fn assemble(&self, batch: &ArrayRef) -> VortexResult<ArrayRef> {
        if self.columns.is_empty() {
            return Ok(batch.clone());
        }
        let field = |i: usize| {
            if let Some(fields) = batch.as_opt::<Struct>() {
                Ok(fields.unmasked_field(i).clone())
            } else {
                batch.get_item(batch.dtype().as_struct_fields().names()[i].clone())
            }
        };
        let len = batch.len();
        let mut fields = Vec::with_capacity(self.columns.len());
        for state in &self.columns {
            fields.push(match state {
                State::Column(i) => field(*i)?,
                State::Pair(names, [l, r]) => StructArray::try_new(
                    names.clone(),
                    vec![field(*l)?, field(*r)?],
                    len,
                    Validity::NonNullable,
                )?
                .into_array(),
            });
        }
        Ok(StructArray::try_new(
            self.dtype.as_struct_fields().names().clone(),
            fields,
            len,
            Validity::NonNullable,
        )?
        .into_array())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use scandal_vortex_kernels::AccumulatorSet;
    use scandal_vortex_kernels::group_by::AtomicGroupByCardinalityPolicy;
    use vortex_array::ExecutionCtx;
    use vortex_array::aggregate_fn::combined::PairOptions;
    use vortex_array::aggregate_fn::fns::{mean::Mean, sum::Sum};
    use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};
    use vortex_array::arrays::PrimitiveArray;

    #[test]
    fn shared_states_match_independent_partials() -> VortexResult<()> {
        let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
        let input =
            PrimitiveArray::from_option_iter([Some(2i32), None, Some(2), Some(5)]).into_array();
        let expr = BoundExpression::new_root(input.dtype().clone());
        let opts = NumericalAggregateOpts::default();
        let pair = PairOptions(opts, opts);
        let logical = vec![
            AggRequest::expr(expr.clone(), Count.bind(opts)),
            AggRequest::expr(expr.clone(), Mean::combined().bind(pair.clone())),
            AggRequest::expr(expr.clone(), Sum.bind(opts)),
            AggRequest::combined(expr.clone(), Mean, pair),
        ];
        assert_eq!(logical[1], logical[3]);
        for keys in [vec![], vec![expr]] {
            let mut physical = logical.clone();
            let layout = StateLayout::bind(&keys, &mut physical)?;
            assert_eq!(physical.len(), 2);
            for batch in [input.slice(0..0)?, input.clone()] {
                let mut evaluate = |requests: &[AggRequest]| {
                    if !keys.is_empty() {
                        return AtomicGroupByCardinalityPolicy::new()
                            .group(&batch, &keys, requests, &mut ctx);
                    }
                    let mut acc = AccumulatorSet::try_new(requests)?;
                    acc.accumulate_batch(requests, &batch, &mut ctx)?;
                    acc.flush_partials(group_by_field_names(0, requests.len()))
                };
                let expected = evaluate(&logical)?;
                let actual = layout.assemble(&evaluate(&physical)?)?;
                assert_eq!(actual.dtype(), expected.dtype());
                assert_eq!(actual.len(), expected.len());
                for i in 0..actual.len() {
                    assert_eq!(
                        actual.execute_scalar(i, &mut ctx)?,
                        expected.execute_scalar(i, &mut ctx)?
                    );
                }
            }
        }
        Ok(())
    }

    #[test]
    fn only_counts_including_nans_share_the_row_count() -> VortexResult<()> {
        let dtype = DType::Primitive(vortex_array::dtype::PType::F64, Nullability::NonNullable);
        let mut requests = vec![
            AggRequest::row_count(),
            AggRequest::root(
                dtype.clone(),
                Count.bind(NumericalAggregateOpts::include_nans()),
            ),
            AggRequest::root(dtype, Count.bind(NumericalAggregateOpts::skip_nans())),
        ];
        StateLayout::bind(&[], &mut requests)?;
        assert_eq!(requests.len(), 2);
        assert!(requests[0].is_row_count());
        assert!(requests[1].func().as_opt::<Count>().unwrap().skip_nans);
        Ok(())
    }

    #[test]
    fn distinct_nan_and_reassociation_policies_keep_separate_slots() -> VortexResult<()> {
        let dtype = DType::Primitive(vortex_array::dtype::PType::F64, Nullability::Nullable);
        let skip = NumericalAggregateOpts::skip_nans();
        let include = NumericalAggregateOpts::include_nans();
        let mean = AggRequest::root(
            dtype.clone(),
            Mean::combined().bind(PairOptions(skip, include)),
        );
        let sum = AggRequest::root(dtype.clone(), Sum.bind(skip));
        let mut requests = vec![
            mean.with_float_reassociation(),
            sum.clone(),
            sum.with_float_reassociation(),
            AggRequest::root(dtype.clone(), Count.bind(skip)),
            AggRequest::root(dtype, Count.bind(include)),
        ];
        StateLayout::bind(&[], &mut requests)?;
        assert_eq!(requests.len(), 4);
        assert!(requests[0].allows_float_reassociation());
        assert!(!requests[2].allows_float_reassociation());
        Ok(())
    }
}
