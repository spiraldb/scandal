use super::*;
use scandal_next::condition::InclusiveUpper;
use scandal_next::kernel::group_by::{AtomicGroupByCardinalityPolicy, PartialMerger};
use scandal_next::plan::{
    AggRequest, AggregateArgs, AggregateEmptyOptions, AggregateFnId, AggregateFnVTable,
    AggregateFnVTableExt,
};
use vortex_array::{Columnar, scalar::PValue};

type Args<'a> = AggregateArgs<'a, AggregateEmptyOptions>;

/// Commutative bitwise XOR-Avalanche digest over non-null `u64` keys.
#[derive(Clone, Debug)]
struct XorHash;

impl XorHash {
    #[inline]
    const fn mix(mut x: u64) -> u64 {
        x ^= x >> 30;
        x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x ^= x >> 27;
        x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
        x ^ (x >> 31)
    }
}

impl AggregateFnVTable for XorHash {
    type Options = AggregateEmptyOptions;
    type Partial = u64;

    fn id(&self) -> AggregateFnId {
        static ID: CachedId = CachedId::new("test.xor_hash");
        *ID
    }

    fn return_dtype(&self, _options: &Self::Options, input_dtype: &DType) -> Option<DType> {
        matches!(input_dtype, DType::Primitive(PType::U64, _))
            .then_some(DType::Primitive(PType::U64, Nullability::NonNullable))
    }

    fn partial_dtype(&self, options: &Self::Options, input_dtype: &DType) -> Option<DType> {
        self.return_dtype(options, input_dtype)
    }

    fn empty_partial(&self, _args: Args<'_>) -> VortexResult<Self::Partial> {
        Ok(0)
    }

    fn partial_from_scalar(&self, _args: Args<'_>, scalar: &Scalar) -> VortexResult<Self::Partial> {
        scalar
            .as_primitive_opt()
            .and_then(|p| p.as_::<u64>())
            .ok_or_else(|| vortex_err!("expected non-null u64 partial, got {scalar:?}"))
    }

    fn merge_partials(
        &self,
        _args: Args<'_>,
        first: Self::Partial,
        second: Self::Partial,
    ) -> VortexResult<Self::Partial> {
        Ok(first ^ second)
    }

    fn to_scalar(&self, _args: Args<'_>, partial: &Self::Partial) -> VortexResult<Scalar> {
        Ok(Scalar::primitive(*partial, Nullability::NonNullable))
    }

    fn is_saturated(&self, _args: Args<'_>, _partial: &Self::Partial) -> bool {
        false
    }

    fn accumulate(
        &self,
        _args: Args<'_>,
        partial: &mut Self::Partial,
        batch: &Columnar,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        let arr = match batch {
            Columnar::Canonical(c) => c.clone().into_array(),
            Columnar::Constant(c) => c.clone().into_array(),
        };
        let valid = arr.validity()?.execute_mask(arr.len(), ctx)?;
        let prim = arr.execute::<PrimitiveArray>(ctx)?;
        for (i, &v) in prim.as_slice::<u64>().iter().enumerate() {
            if valid.value(i) {
                *partial ^= Self::mix(v);
            }
        }
        Ok(())
    }

    fn finalize(&self, _args: Args<'_>, states: ArrayRef) -> VortexResult<ArrayRef> {
        Ok(states)
    }

    fn finalize_scalar(&self, args: Args<'_>, partial: &Self::Partial) -> VortexResult<Scalar> {
        self.to_scalar(args, partial)
    }
}

/// Custom `SumOfSquares` (`SUM(x * x)`) over nullable `i64` inputs.
#[derive(Clone, Debug)]
struct SumOfSquares;

impl AggregateFnVTable for SumOfSquares {
    type Options = AggregateEmptyOptions;
    type Partial = i64;

    fn id(&self) -> AggregateFnId {
        static ID: CachedId = CachedId::new("test.sum_of_squares");
        *ID
    }

    fn return_dtype(&self, _options: &Self::Options, input_dtype: &DType) -> Option<DType> {
        matches!(input_dtype, DType::Primitive(PType::I64, _))
            .then_some(DType::Primitive(PType::I64, Nullability::NonNullable))
    }

    fn partial_dtype(&self, options: &Self::Options, input_dtype: &DType) -> Option<DType> {
        self.return_dtype(options, input_dtype)
    }

    fn empty_partial(&self, _args: Args<'_>) -> VortexResult<Self::Partial> {
        Ok(0)
    }

    fn partial_from_scalar(&self, _args: Args<'_>, scalar: &Scalar) -> VortexResult<Self::Partial> {
        let prim = scalar
            .as_primitive_opt()
            .ok_or_else(|| vortex_err!("expected i64 partial, got {scalar:?}"))?;
        match prim.pvalue() {
            Some(PValue::I64(v)) => Ok(v),
            other => vortex_bail!("expected i64 pvalue, got {other:?}"),
        }
    }

    fn merge_partials(
        &self,
        _args: Args<'_>,
        first: Self::Partial,
        second: Self::Partial,
    ) -> VortexResult<Self::Partial> {
        first
            .checked_add(second)
            .ok_or_else(|| vortex_err!("SumOfSquares i64 overflow"))
    }

    fn to_scalar(&self, _args: Args<'_>, partial: &Self::Partial) -> VortexResult<Scalar> {
        Ok(Scalar::primitive(*partial, Nullability::NonNullable))
    }

    fn is_saturated(&self, _args: Args<'_>, _partial: &Self::Partial) -> bool {
        false
    }

    fn accumulate(
        &self,
        _args: Args<'_>,
        partial: &mut Self::Partial,
        batch: &Columnar,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        let arr = match batch {
            Columnar::Canonical(c) => c.clone().into_array(),
            Columnar::Constant(c) => c.clone().into_array(),
        };
        let valid = arr.validity()?.execute_mask(arr.len(), ctx)?;
        let prim = arr.execute::<PrimitiveArray>(ctx)?;
        for (i, &v) in prim.as_slice::<i64>().iter().enumerate() {
            if valid.value(i) {
                let sq = v
                    .checked_mul(v)
                    .ok_or_else(|| vortex_err!("SumOfSquares i64 overflow"))?;
                *partial = partial
                    .checked_add(sq)
                    .ok_or_else(|| vortex_err!("SumOfSquares i64 overflow"))?;
            }
        }
        Ok(())
    }

    fn finalize(&self, _args: Args<'_>, states: ArrayRef) -> VortexResult<ArrayRef> {
        Ok(states)
    }

    fn finalize_scalar(&self, args: Args<'_>, partial: &Self::Partial) -> VortexResult<Scalar> {
        self.to_scalar(args, partial)
    }
}
#[test]
fn custom_external_aggregate_fn_vtable_xor_hash_and_sum_of_squares_e2e() -> VortexResult<()> {
    let keys = PrimitiveArray::from_option_iter([Some(1u64), Some(2), Some(1), None, Some(3)])
        .into_array();
    let values = PrimitiveArray::from_option_iter([Some(3i64), None, Some(-4), Some(5), Some(1)])
        .into_array();
    let table = group(vec![
        ColumnPlan::resident(keys),
        ColumnPlan::resident(values),
    ]);
    let plan = Arc::new(Plan::concat(
        table.dtype().clone(),
        vec![table.clone(), table.clone(), table],
    )?);
    let measures = vec![
        AggRequest::top_field(
            plan.dtype(),
            FieldOrdinal(0),
            XorHash.bind(AggregateEmptyOptions),
        )?,
        AggRequest::top_field(
            plan.dtype(),
            FieldOrdinal(1),
            SumOfSquares.bind(AggregateEmptyOptions),
        )?,
    ];
    let (answer, _) = image::reduce(
        plan,
        &SESSION,
        &[] as &[&[u8]],
        |_| unreachable!(),
        measures,
        None,
    );
    assert_eq!(
        answer,
        [
            Scalar::from(XorHash::mix(2) ^ XorHash::mix(3)),
            Scalar::from(153i64)
        ]
    );
    Ok(())
}

#[test]
fn custom_state_is_the_same_for_exact_zones_groups_and_host_merge() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(SESSION.clone());
    let input = PrimitiveArray::from_iter([3i64, 3, -4, -4]).into_array();
    let zones = ZoneTable::from_zones(
        input.dtype().clone(),
        vec![2, 4].into(),
        &[3i64, -4].map(|v| Zone {
            min: Some(v.into()),
            upper: Some(InclusiveUpper(v.into())),
            null_count: Some(0),
            ..Zone::default()
        }),
        &mut ctx,
    )?;
    let column = Plan::array(
        4,
        input.dtype().clone(),
        Cell::ready(0u8),
        |_| unreachable!(),
    );
    let cell = Cell::ready(zones);
    let plan = Arc::into_inner(group(vec![Arc::new(column)]))
        .unwrap()
        .with_evidence(Evidence::Zones(Arc::new(move |_| Some(cell.clone()))));
    let reqs = [AggRequest::top_field(
        plan.dtype(),
        FieldOrdinal(0),
        SumOfSquares.bind(AggregateEmptyOptions),
    )?];
    let partial = plan.scalar_partial(&reqs, &mut ctx).unwrap();
    assert!(PartialMerger::new(&reqs, |_| false).is_err());
    let mut merger = PartialMerger::new(&reqs, |_| true)?;
    merger.merge(&partial, &mut ctx)?;
    assert_eq!(merger.finish()?, [50i64.into()]);
    let batch = StructArray::from_fields(&[("a", input)])?.into_array();
    let key = col("a").bind(batch.dtype())?;
    let groups = AtomicGroupByCardinalityPolicy::new()
        .group(&batch, &[key], &reqs, &mut ctx)?
        .execute::<StructArray>(&mut ctx)?;
    assert_eq!(groups.len(), 2);
    for i in 0..2 {
        let key = groups
            .unmasked_field(0)
            .execute_scalar(i, &mut ctx)?
            .as_primitive()
            .as_::<i64>()
            .unwrap();
        assert_eq!(
            groups.unmasked_field(1).execute_scalar(i, &mut ctx)?,
            Scalar::from(2 * key * key)
        );
    }
    Ok(())
}
