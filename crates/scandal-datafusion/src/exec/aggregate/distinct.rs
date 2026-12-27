//! Exact COUNT(DISTINCT) for Int64. Each accumulator owns its keys until it
//! exports a partial. Only the final aggregation may replace a set by its size.

use std::sync::Arc;

use arrow_array::{ArrayRef as ArrowArrayRef, Int64Array, ListArray};
use arrow_schema::DataType;
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::common::{DataFusionError, Result as DFResult};
use rustc_hash::FxHashSet;
use scandal::kernel::group_by::AtomicGroupByCardinalityPolicy;
use scandal::plan::{AggregateArgs, AggregateEmptyOptions, AggregateFnId, AggregateFnVTable};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{Dict, PrimitiveArray, StructArray};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, Canonical, Columnar, ExecutionCtx, IntoArray};
use vortex_buffer::{Alignment, Buffer, BufferMut};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_session::registry::CachedId;

#[cfg(test)]
use super::partial::MAX_INPUT_ROWS;
use crate::provider::vortex_to_df_err;

#[derive(Clone, Debug)]
pub(super) struct DistinctCount;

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

    pub(super) fn key_count(scalar: &Scalar) -> VortexResult<usize> {
        Ok(Self::words(scalar)?.len())
    }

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

    /// Convert one Vortex partial to DataFusion's single-row `List<Int64>` state.
    /// Zero-copies aligned little-endian buffers directly into Arrow `ScalarBuffer<i64>`.
    pub(super) fn arrow_state(scalar: &Scalar, target: &DataType) -> DFResult<ArrowArrayRef> {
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
            let words = Self::words(scalar).map_err(vortex_to_df_err)?;
            Int64Array::from_iter_values(words.iter().copied().map(i64::from_le_bytes))
        };
        Ok(Arc::new(ListArray::try_new(
            Arc::clone(field),
            OffsetBuffer::new(vec![0, end].into()),
            Arc::new(values),
            None,
        )?))
    }

    /// Convert an in-memory `FxHashSet<i64>` directly into DataFusion's single-row `List<Int64>`
    /// state without any intermediate `Scalar::binary` serialization.
    pub(super) fn arrow_state_from_set(
        keys: &FxHashSet<i64>,
        target: &DataType,
    ) -> DFResult<ArrowArrayRef> {
        let DataType::List(field) = target else {
            return Err(DataFusionError::Internal(format!(
                "Expected List<Int64> DISTINCT state, got {target}"
            )));
        };
        let end = i32::try_from(keys.len()).map_err(|_| {
            DataFusionError::Execution("DISTINCT state exceeds Arrow List capacity".into())
        })?;
        let values = Int64Array::from_iter_values(keys.iter().copied());
        Ok(Arc::new(ListArray::try_new(
            Arc::clone(field),
            OffsetBuffer::new(vec![0, end].into()),
            Arc::new(values),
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
        #[cfg(test)]
        tests::observe(partial);
        if cfg!(target_endian = "little") {
            let mut buf = BufferMut::<i64>::with_capacity(partial.len());
            buf.extend(partial.iter().copied());
            Ok(Scalar::binary(
                buf.freeze().into_byte_buffer(),
                Nullability::NonNullable,
            ))
        } else {
            let mut bytes = Vec::new();
            bytes
                .try_reserve_exact(partial.len().saturating_mul(size_of::<i64>()))
                .map_err(|err| vortex_err!("Cannot allocate DISTINCT partial: {err}"))?;
            for key in partial {
                bytes.extend_from_slice(&key.to_le_bytes());
            }
            Ok(Scalar::binary(bytes, Nullability::NonNullable))
        }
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
        let mut counts = Vec::with_capacity(states.len());
        for i in 0..states.len() {
            let partial = states.execute_scalar(i, &mut ctx)?;
            counts.push(Self::count(Self::words(&partial)?.len())?);
        }
        Ok(PrimitiveArray::from_iter(counts).into_array())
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
    use std::cell::Cell;
    use vortex_array::arrays::DictArray;

    use scandal::operator::scan::ScanRequest;
    use scandal::operator::scan::{Scan, ScanOrder, ScanWorkerProgress};
    use scandal::plan::{AggRequest, AggregateFnVTableExt, RowIdLeaf};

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
        let mut acc = DistinctCount
            .bind(AggregateEmptyOptions)
            .accumulator(dict.dtype())?;
        acc.accumulate(&dict, &mut ctx)?;
        let mut keys = FxHashSet::default();
        DistinctCount::extend_set(&acc.flush()?, &mut keys)?;
        assert_eq!(keys, [-1i64, 9].into_iter().collect());
        Ok(())
    }

    // The inline driver runs on this thread. Observe the actual hash table
    // before serialization, independent of the consumer's output buffers.
    thread_local! {
        static PEAK: Cell<(usize, usize)> = const { Cell::new((0, 0)) };
    }

    pub(super) fn observe(keys: &FxHashSet<i64>) {
        let (count, capacity) = PEAK.get();
        PEAK.set((count.max(keys.len()), capacity.max(keys.capacity())));
    }

    #[test]
    fn cardinality_growth_produces_more_states_at_constant_capacity() -> VortexResult<()> {
        let mut first_capacity = None;
        for windows in [1, 128] {
            PEAK.set((0, 0));
            let rows = windows * MAX_INPUT_ROWS.get();
            let root = RowIdLeaf::new_i64(0, rows as u64).into_plan();
            let request = AggRequest::root(
                root.dtype().clone(),
                DistinctCount.bind(AggregateEmptyOptions),
            );
            let request =
                ScanRequest::new(None, scandal::plan::Emit::scalar_aggregate(vec![request]))
                    .with_reorderable_aggregates(|req| req.func().is::<DistinctCount>());
            let scan = Scan::builder(root, request, ScanOrder::Unordered)?
                .start_partials(MAX_INPUT_ROWS)?;
            let mut worker = scan.worker();
            let mut ctx = ExecutionCtx::new(scan.session().clone());
            let mut emitted = 0;
            let mut total = 0;
            loop {
                match worker.step()? {
                    ScanWorkerProgress::Compute(work) => {
                        worker.complete(work.execute())?;
                        continue;
                    }
                    ScanWorkerProgress::Batch(batch) => {
                        let row = batch.execute_scalar(0, &mut ctx)?;
                        let value = row
                            .as_struct()
                            .field_by_idx(0)
                            .ok_or_else(|| vortex_err!("Missing set"))?;
                        let keys = DistinctCount::words(&value)?;
                        assert!(keys.len() <= MAX_INPUT_ROWS.get());
                        total += keys.len();
                        emitted += 1;
                    }
                    ScanWorkerProgress::Yield => {}
                    ScanWorkerProgress::Done => break,
                    _ => vortex_bail!("Resident input requested I/O"),
                }
            }
            let (peak, capacity) = PEAK.get();
            eprintln!("unique={rows} partials={emitted} peak_keys={peak} peak_capacity={capacity}");
            assert_eq!(total, rows);
            assert!(emitted >= windows);
            assert_eq!(peak, MAX_INPUT_ROWS.get());
            assert_eq!(capacity, *first_capacity.get_or_insert(capacity));
        }
        Ok(())
    }
}
