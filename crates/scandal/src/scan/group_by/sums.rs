//! One pass over the rows, emitting mergeable partials in active-slot order.

use super::*;
use crate::plan::{IntegerSum, SumWidth};
use vortex_array::aggregate_fn::combined::Combined;
use vortex_array::aggregate_fn::fns::mean::Mean;
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::arrays::{BoolArray, DecimalArray};
use vortex_array::dtype::NativePType;
use vortex_mask::Mask;

#[derive(Clone, Copy, Debug)]
pub(super) enum SlotSum {
    Wide,
    SumV2 {
        skip_nans: bool,
    },
    Mean {
        skip_nans: bool,
        skip_count_nans: bool,
    },
}

impl SlotSum {
    pub(super) fn classify(req: &AggRequest, dtype: &DType) -> Option<Self> {
        if req.func().as_opt::<IntegerSum>() == Some(&SumWidth::Wide) && dtype.is_signed_int() {
            return Some(Self::Wide);
        }
        if !dtype.is_int() && !matches!(dtype, DType::Primitive(PType::F32 | PType::F64, _)) {
            return None;
        }
        if let Some(opts) = req.func().as_opt::<SumV2>() {
            return Some(Self::SumV2 {
                skip_nans: opts.skip_nans,
            });
        }
        req.func()
            .as_opt::<Combined<Mean>>()
            .map(|opts| Self::Mean {
                skip_nans: opts.0.skip_nans,
                skip_count_nans: opts.1.skip_nans,
            })
    }
}

#[derive(Default, Clone, Copy)]
struct Partial<S> {
    sum: S,
    count: u64,
    overflow: bool,
}

impl Slots<'_> {
    /// Floating-point input must be all valid. Groups with nulls use Vortex
    /// to preserve the reduction order across validity runs.
    pub(super) fn sum(
        &self,
        kind: SlotSum,
        input: &PrimitiveArray,
        out: &DType,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        match input.ptype() {
            PType::F32 => return self.floats(kind, input.as_slice::<f32>()),
            PType::F64 => return self.floats(kind, input.as_slice::<f64>()),
            _ => {}
        }
        let valid = input.validity()?.execute_mask(input.len(), ctx)?;
        if let SlotSum::Wide = kind {
            // At most usize::MAX signed 64-bit inputs fit in i128.
            let mut sums = vec![None; self.counts.len()];
            match_each_integer_ptype!(input.ptype(), |T| {
                self.visit(input.as_slice::<T>(), &valid, |slot, value| {
                    *sums[slot].get_or_insert(0i128) += i128::from(value);
                });
            });
            let decimal = out
                .as_decimal_opt()
                .ok_or_else(|| vortex_err!("expected wide decimal"))?;
            return Ok(DecimalArray::from_option_iter(
                self.active.iter().map(|&s| sums[s]),
                *decimal,
            )
            .into_array());
        }
        macro_rules! reduce {
            ($t:ty, $s:ty) => {
                self.reduce(kind, input.as_slice::<$t>(), &valid, <$s>::checked_add)
            };
        }
        match input.ptype() {
            PType::I8 => reduce!(i8, i64),
            PType::I16 => reduce!(i16, i64),
            PType::I32 => reduce!(i32, i64),
            PType::I64 => reduce!(i64, i64),
            PType::U8 => reduce!(u8, u64),
            PType::U16 => reduce!(u16, u64),
            PType::U32 => reduce!(u32, u64),
            PType::U64 => reduce!(u64, u64),
            _ => vortex_bail!("unsupported slot sum input"),
        }
    }

    fn visit<T: Copy>(&self, values: &[T], valid: &Mask, mut f: impl FnMut(usize, T)) {
        let all = valid.all_true();
        for (row, (&value, &slot)) in values.iter().zip(self.rows).enumerate() {
            if all || valid.value(row) {
                f(slot as usize, value);
            }
        }
    }

    fn reduce<T: Copy, S: NativePType + From<T>>(
        &self,
        kind: SlotSum,
        values: &[T],
        valid: &Mask,
        add: impl Fn(S, S) -> Option<S>,
    ) -> VortexResult<ArrayRef> {
        let mut states = vec![Partial::<S>::default(); self.counts.len()];
        self.visit(values, valid, |slot, value| {
            let state = &mut states[slot];
            let value = <S as From<T>>::from(value);
            state.count += 1;
            if !state.overflow {
                match add(state.sum, value) {
                    Some(sum) => state.sum = sum,
                    None => state.overflow = true,
                }
            }
        });
        self.finish_sum(kind, &states)
    }

    // Match Vortex sum_float_all: short groups fold in order, larger
    // groups use sixteen interleaved sums merged by halving the lane count.
    // A skipped NaN occupies a lane even if it does not contribute to Count.
    fn floats<T: Copy + Into<f64>>(&self, kind: SlotSum, values: &[T]) -> VortexResult<ArrayRef> {
        let (skip_sum, skip_count) = match kind {
            // A skipped NaN still makes a SumV2 partial nonempty.
            SlotSum::SumV2 { skip_nans } => (skip_nans, false),
            SlotSum::Mean {
                skip_nans,
                skip_count_nans,
            } => (skip_nans, skip_count_nans),
            SlotSum::Wide => unreachable!(),
        };
        const LANES: usize = 16;
        let mut states = vec![Partial::<f64>::default(); self.counts.len()];
        let mut index = vec![usize::MAX; self.counts.len()];
        let mut lanes = Vec::new();
        for &slot in self.active {
            if self.counts[slot] >= LANES as u64 {
                index[slot] = lanes.len();
                lanes.push(([0.0; LANES], 0usize));
            }
        }
        for (&slot, &value) in self.rows.iter().zip(values) {
            let slot = slot as usize;
            let state = &mut states[slot];
            let x = value.into();
            let nan = x.is_nan();
            state.count += u64::from(!skip_count || !nan);
            let x = if nan && skip_sum { 0.0 } else { x };
            if let Some((sums, next)) = lanes.get_mut(index[slot]) {
                sums[*next] += x;
                *next = (*next + 1) % LANES;
            } else {
                state.sum += x;
            }
        }
        for &slot in self.active {
            if let Some((sums, _)) = lanes.get_mut(index[slot]) {
                let mut width = LANES;
                while width > 1 {
                    width /= 2;
                    for i in 0..width {
                        sums[i] += sums[i + width];
                    }
                }
                states[slot].sum = sums[0];
            }
        }
        self.finish_sum(kind, &states)
    }

    fn finish_sum<S: NativePType>(
        &self,
        kind: SlotSum,
        states: &[Partial<S>],
    ) -> VortexResult<ArrayRef> {
        let active = || self.active.iter().map(|&s| states[s]);
        let n = self.active.len();
        let partials = match kind {
            SlotSum::SumV2 { .. } => StructArray::try_new(
                FieldNames::from(["sum", "is_overflow", "is_empty"]),
                vec![
                    PrimitiveArray::from_iter(active().map(|p| p.sum)).into_array(),
                    BoolArray::from_iter(active().map(|p| p.overflow)).into_array(),
                    BoolArray::from_iter(active().map(|p| p.count == 0)).into_array(),
                ],
                n,
                Validity::AllValid,
            )?,
            SlotSum::Mean { .. } => StructArray::try_new(
                FieldNames::from(["sum", "count"]),
                vec![
                    PrimitiveArray::from_option_iter(
                        active().map(|p| (!p.overflow).then_some(p.sum)),
                    )
                    .into_array(),
                    PrimitiveArray::from_iter(active().map(|p| p.count)).into_array(),
                ],
                n,
                Validity::NonNullable,
            )?,
            SlotSum::Wide => unreachable!(),
        };
        Ok(partials.into_array())
    }
}
