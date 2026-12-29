// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! DuckDB's integer AVG converts to floating point after merging the sum and count.

use num_traits::AsPrimitive;
use scandal_next::plan::IntegerSum;
use scandal_next::plan::SumWidth;
use vortex::aggregate_fn::AggregateArgs;
use vortex::aggregate_fn::AggregateFnId;
use vortex::aggregate_fn::NumericalAggregateOpts;
use vortex::aggregate_fn::combined::BinaryCombined;
use vortex::aggregate_fn::combined::CombinedOptions;
use vortex::aggregate_fn::combined::PairOptions;
use vortex::aggregate_fn::fns::count::Count;
use vortex::array::ArrayRef;
use vortex::dtype::DType;
use vortex::dtype::Nullability::Nullable;
use vortex::dtype::PType;
use vortex::error::VortexResult;
use vortex::error::vortex_bail;
use vortex::error::vortex_err;
use vortex::scalar::Scalar;
use vortex::session::VortexSession;
use vortex::session::registry::CachedId;

use crate::cpp;

#[derive(Debug, Clone)]
pub(crate) struct IntegerMean;

impl BinaryCombined for IntegerMean {
    type Left = IntegerSum;
    type Right = Count;

    fn id(&self) -> AggregateFnId {
        static ID: CachedId = CachedId::new("scandal.duckdb.integer_mean");
        *ID
    }

    fn serialize(&self, options: &CombinedOptions<Self>) -> VortexResult<Option<Vec<u8>>> {
        Ok(
            (*options == PairOptions(SumWidth::Wide, NumericalAggregateOpts::default()))
                .then(Vec::new),
        )
    }

    fn deserialize(
        &self,
        metadata: &[u8],
        _: &VortexSession,
    ) -> VortexResult<CombinedOptions<Self>> {
        if !metadata.is_empty() {
            vortex_bail!("unexpected integer mean options");
        }
        Ok(PairOptions(
            SumWidth::Wide,
            NumericalAggregateOpts::default(),
        ))
    }

    fn left(&self) -> IntegerSum {
        IntegerSum
    }

    fn right(&self) -> Count {
        Count
    }

    fn return_dtype(&self, options: &CombinedOptions<Self>, input: &DType) -> Option<DType> {
        (options.0 == SumWidth::Wide && input.is_signed_int())
            .then_some(DType::Primitive(PType::F64, Nullable))
    }

    fn finalize(
        &self,
        _: AggregateArgs<'_, CombinedOptions<Self>>,
        _: ArrayRef,
        _: ArrayRef,
    ) -> VortexResult<ArrayRef> {
        vortex_bail!("DuckDB only pushes ungrouped integer AVG")
    }

    fn finalize_scalar(
        &self,
        args: AggregateArgs<'_, CombinedOptions<Self>>,
        sum: Scalar,
        count: Scalar,
    ) -> VortexResult<Scalar> {
        let count = count
            .as_primitive()
            .typed_value::<u64>()
            .ok_or_else(|| vortex_err!("missing integer AVG count"))?;
        if count == 0 {
            return Ok(Scalar::null(args.return_dtype.clone()));
        }
        let sum = IntegerSum::wide_value(&sum)?
            .ok_or_else(|| vortex_err!("missing integer AVG sum for {count} values"))?;
        let mean = if matches!(args.dtype, DType::Primitive(PType::I8 | PType::I16, _)) {
            // DuckDB's SMALLINT overload casts its BIGINT total directly to DOUBLE.
            i64::try_from(sum)? as f64 / count as f64
        } else {
            let value = cpp::duckdb_hugeint {
                lower: sum.as_(),
                upper: (sum >> 64).as_(),
            };
            // SAFETY: both arguments are passed by value and count is nonzero.
            unsafe { cpp::duckdb_vx_hugeint_average(value, count) }
        };
        Ok(Scalar::primitive(mean, Nullable))
    }
}
