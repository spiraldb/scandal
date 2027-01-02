//! Exact Int64 sets for partial DISTINCT aggregates. DataFusion merges the sets
//! and computes the final count, sum or average.

use std::sync::Arc;

use arrow_array::{ArrayRef as ArrowArrayRef, Int64Array, ListArray};
use arrow_schema::DataType;
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::common::{DataFusionError, Result as DFResult};
use rustc_hash::FxHashSet;
use scandal_vortex_kernels::group_by::AtomicGroupByCardinalityPolicy;
use vortex_array::aggregate_fn::{
    AggregateArgs, AggregateFnId, AggregateFnVTable, EmptyOptions as AggregateEmptyOptions,
};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{Dict, PrimitiveArray, StructArray};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, Columnar, ExecutionCtx, IntoArray};
use vortex_buffer::{Alignment, Buffer, BufferAllocatorRef};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_session::registry::CachedId;

use crate::to_df;

// Vortex flushes a partial without an execution context. Capture the scan
// allocator at binding so Arrow can borrow the resulting keys directly.
#[derive(Clone, Debug)]
pub(super) struct DistinctCount(pub(super) BufferAllocatorRef);

impl DistinctCount {
    // An internal partial contains exactly one little-endian word per distinct
    // non-null key, in unspecified order. No sentinel, even for the empty set.
    fn words(scalar: &Scalar) -> VortexResult<&[[u8; 8]]> {
        vortex_ensure!(
            matches!(scalar.dtype(), DType::Binary(_)),
            "Expected binary DISTINCT partial, got {}",
            scalar.dtype()
        );
        let bytes = scalar
            .as_binary()
            .value()
            .ok_or_else(|| vortex_err!("Null DISTINCT partial"))?;
        let (words, tail) = bytes.as_slice().as_chunks::<8>();
        vortex_ensure!(tail.is_empty(), "Truncated DISTINCT partial");
        Ok(words)
    }

    #[cfg(test)]
    pub(super) fn extend_set(scalar: &Scalar, out: &mut FxHashSet<i64>) -> VortexResult<()> {
        let words = Self::words(scalar)?;
        for &word in words {
            out.insert(i64::from_le_bytes(word));
        }
        Ok(())
    }

    fn count(len: usize) -> VortexResult<i64> {
        i64::try_from(len).map_err(|_| vortex_err!("COUNT(DISTINCT) exceeds Int64"))
    }

    /// Convert one partial to the list type of the final accumulator.
    /// Zero-copies aligned little-endian buffers directly into Arrow `ScalarBuffer<i64>`.
    pub(super) fn arrow_state(
        scalar: &Scalar,
        target: &DataType,
        allocator: &BufferAllocatorRef,
    ) -> DFResult<ArrowArrayRef> {
        let DataType::List(field) = target else {
            return Err(DataFusionError::Internal(format!(
                "Expected List<Int64> DISTINCT state, got {target}"
            )));
        };
        if !matches!(scalar.dtype(), DType::Binary(_)) {
            return Err(DataFusionError::Internal(format!(
                "Expected binary DISTINCT partial, got {}",
                scalar.dtype()
            )));
        }
        let bytes = scalar
            .as_binary()
            .value()
            .ok_or_else(|| DataFusionError::Internal("Null DISTINCT partial".into()))?;
        if bytes.len() % size_of::<i64>() != 0 {
            return Err(DataFusionError::Internal(
                "Truncated DISTINCT partial".into(),
            ));
        }
        let num_keys = bytes.len() / size_of::<i64>();
        // The producer bounds each partial (one window or one decoded
        // batch). Arrow List offsets impose the common representation limit.
        let end = i32::try_from(num_keys).map_err(|_| {
            DataFusionError::Execution("DISTINCT state exceeds Arrow List capacity".into())
        })?;
        let values = if cfg!(target_endian = "little") && bytes.is_aligned(Alignment::of::<i64>()) {
            let scalar_buf =
                Buffer::<i64>::from_byte_buffer(bytes.clone()).into_arrow_scalar_buffer();
            Int64Array::new(scalar_buf, None)
        } else {
            let words = Self::words(scalar).map_err(to_df)?;
            let mut values = allocator.with_capacity::<i64>(num_keys);
            values.extend(words.iter().copied().map(i64::from_le_bytes));
            Int64Array::new(values.freeze().into_arrow_scalar_buffer(), None)
        };
        Ok(Arc::new(ListArray::try_new(
            Arc::clone(field),
            OffsetBuffer::new(
                allocator
                    .copy_from([0, end])
                    .freeze()
                    .into_arrow_scalar_buffer(),
            ),
            super::partial_array(Arc::new(values), field.data_type())?,
            None,
        )?))
    }
}

impl AggregateFnVTable for DistinctCount {
    type Options = AggregateEmptyOptions;
    type Partial = FxHashSet<i64>;

    fn id(&self) -> AggregateFnId {
        static ID: CachedId = CachedId::new("scandal.count_distinct_i64");
        *ID
    }

    fn return_dtype(&self, _: &Self::Options, input: &DType) -> Option<DType> {
        matches!(input, DType::Primitive(PType::I64, _))
            .then_some(DType::Primitive(PType::I64, Nullability::NonNullable))
    }

    fn partial_dtype(&self, options: &Self::Options, input: &DType) -> Option<DType> {
        self.return_dtype(options, input)?;
        Some(DType::Binary(Nullability::NonNullable))
    }

    fn empty_partial(&self, _: AggregateArgs<'_, Self::Options>) -> VortexResult<Self::Partial> {
        Ok(FxHashSet::default())
    }

    fn partial_from_scalar(
        &self,
        _: AggregateArgs<'_, Self::Options>,
        scalar: &Scalar,
    ) -> VortexResult<Self::Partial> {
        Ok(Self::words(scalar)?
            .iter()
            .copied()
            .map(i64::from_le_bytes)
            .collect())
    }

    fn merge_partials(
        &self,
        _: AggregateArgs<'_, Self::Options>,
        mut first: Self::Partial,
        mut second: Self::Partial,
    ) -> VortexResult<Self::Partial> {
        if first.len() < second.len() {
            std::mem::swap(&mut first, &mut second);
        }
        for key in second {
            first.insert(key);
        }
        Ok(first)
    }

    fn to_scalar(
        &self,
        _: AggregateArgs<'_, Self::Options>,
        partial: &Self::Partial,
    ) -> VortexResult<Scalar> {
        let mut buf = self.0.with_capacity::<i64>(partial.len());
        buf.extend(partial.iter().copied().map(i64::to_le));
        Ok(Scalar::binary(
            buf.freeze().into_byte_buffer(),
            Nullability::NonNullable,
        ))
    }

    fn is_saturated(&self, _: AggregateArgs<'_, Self::Options>, _: &Self::Partial) -> bool {
        false
    }

    fn try_accumulate(
        &self,
        args: AggregateArgs<'_, Self::Options>,
        partial: &mut Self::Partial,
        batch: &ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<bool> {
        if !batch.is::<Dict>() {
            return Ok(false);
        }
        // DISTINCT keys use the dictionary coverage proof, or collect hit
        // codes when filtered. The set still coalesces duplicate entries.
        let key = BoundExpression::new_root(batch.dtype().clone());
        let groups = AtomicGroupByCardinalityPolicy::new().group(batch, &[key], &[], ctx)?;
        let groups = groups.execute::<StructArray>(ctx)?;
        let values = groups
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(ctx)?;
        self.accumulate(
            args,
            partial,
            &Columnar::Canonical(Canonical::Primitive(values)),
            ctx,
        )?;
        Ok(true)
    }

    fn accumulate(
        &self,
        _: AggregateArgs<'_, Self::Options>,
        partial: &mut Self::Partial,
        batch: &Columnar,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        vortex_ensure!(
            matches!(batch.dtype(), DType::Primitive(PType::I64, _)),
            "Expected Int64 DISTINCT input, got {}",
            batch.dtype()
        );
        match batch {
            Columnar::Constant(c) => {
                if !c.is_empty()
                    && let Some(key) = c.scalar().as_primitive().as_::<i64>()
                {
                    partial.insert(key);
                }
            }
            Columnar::Canonical(Canonical::Primitive(array)) => {
                let valid = array.validity()?.execute_mask(array.len(), ctx)?;
                vortex_ensure!(
                    array.buffer_handle().is_on_host(),
                    "DISTINCT requires a host primitive buffer"
                );
                let keys = array.as_slice::<i64>();
                // Insert incrementally so a dense low-cardinality input never
                // reserves a hash table proportional to the entire batch.
                if valid.all_true() {
                    for &key in keys {
                        partial.insert(key);
                    }
                } else if !valid.all_false() {
                    for (i, &key) in keys.iter().enumerate() {
                        if valid.value(i) {
                            partial.insert(key);
                        }
                    }
                }
            }
            _ => vortex_bail!("Expected canonical Int64 DISTINCT input"),
        }
        Ok(())
    }

    fn finalize(
        &self,
        _: AggregateArgs<'_, Self::Options>,
        states: ArrayRef,
    ) -> VortexResult<ArrayRef> {
        let mut ctx = ExecutionCtx::new(crate::default_scandal_session());
        let mut counts = self.0.with_capacity::<i64>(states.len());
        for i in 0..states.len() {
            let partial = states.execute_scalar(i, &mut ctx)?;
            counts.push(Self::count(Self::words(&partial)?.len())?);
        }
        Ok(PrimitiveArray::new(counts.freeze(), Validity::NonNullable).into_array())
    }

    fn finalize_scalar(
        &self,
        _: AggregateArgs<'_, Self::Options>,
        partial: &Self::Partial,
    ) -> VortexResult<Scalar> {
        Ok(Scalar::primitive(
            Self::count(partial.len())?,
            Nullability::NonNullable,
        ))
    }
}

#[cfg(test)]
mod tests {
    use vortex_array::arrays::DictArray;

    use vortex_array::aggregate_fn::AggregateFnVTableExt;

    use super::*;

    #[test]
    fn dictionary_distinct_counts_only_referenced_non_null_values() -> VortexResult<()> {
        let values =
            PrimitiveArray::from_option_iter([Some(-1i64), None, Some(7), Some(-1), Some(9)])
                .into_array();
        let codes =
            PrimitiveArray::from_option_iter([Some(3u8), Some(0), Some(1), None, Some(4), Some(3)])
                .into_array();
        let dict = DictArray::try_new(codes, values)?.into_array();
        let mut ctx = ExecutionCtx::new(crate::default_scandal_session());
        let mut acc = DistinctCount(ctx.allocator().clone())
            .bind(AggregateEmptyOptions)
            .accumulator(dict.dtype())?;
        acc.accumulate(&dict, &mut ctx)?;
        let mut keys = FxHashSet::default();
        DistinctCount::extend_set(&acc.flush()?, &mut keys)?;
        assert_eq!(keys, [-1i64, 9].into_iter().collect());
        Ok(())
    }
}
