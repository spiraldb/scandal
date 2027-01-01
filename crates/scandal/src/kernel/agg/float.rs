//! Ordered floating-point SUM and AVG share one f64 left fold.
use super::*;
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::dtype::Nullability::Nullable;
use vortex_array::{Canonical, match_each_float_ptype};

impl SumKind {
    #[inline]
    pub(crate) fn float_nan_flags(self) -> (bool, bool) {
        match self {
            // A skipped NaN still makes a SumV2 partial nonempty.
            SumKind::Legacy { skip_nans }
            | SumKind::SumV2 { skip_nans }
            | SumKind::Nullable { skip_nans } => (skip_nans, false),
            SumKind::Mean {
                skip_nans,
                skip_count_nans,
            } => (skip_nans, skip_count_nans),
            SumKind::Wide => unreachable!(),
        }
    }

    /// Even the primitive Vortex kernel uses independent lanes. Start from the
    /// actual prefix and replace it once, keeping the function's partial schema.
    #[expect(
        clippy::useless_conversion,
        reason = "only the f64 arm is already wide"
    )]
    pub(super) fn fold_float(
        self,
        acc: &mut AccumulatorRef,
        batch: ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        if batch.is_empty() {
            return Ok(());
        }
        let state = acc.partial_scalar()?;
        let fields = state.as_struct_opt();
        let prefix = fields.as_ref().and_then(|s| s.field("sum"));
        let mut sum = prefix
            .as_ref()
            .unwrap_or(&state)
            .as_primitive()
            .as_::<f64>()
            .unwrap_or_default();
        let mut count = fields
            .as_ref()
            .and_then(|s| s.field("count"))
            .and_then(|s| s.as_primitive().as_::<u64>())
            .unwrap_or_default();
        let (skip_sum, skip_count) = self.float_nan_flags();
        let mut add = |x: f64| {
            if !skip_sum || !x.is_nan() {
                sum += x;
            }
            count += u64::from(!skip_count || !x.is_nan());
        };
        match batch.execute::<Columnar>(ctx)? {
            Columnar::Constant(c) => {
                let Some(x) = c.scalar().as_primitive().as_::<f64>() else {
                    return Ok(());
                };
                for _ in 0..c.len() {
                    add(x);
                }
            }
            Columnar::Canonical(Canonical::Primitive(p)) => {
                let valid = p.validity()?.execute_mask(p.len(), ctx)?;
                if valid.all_false() {
                    return Ok(());
                }
                match_each_float_ptype!(p.ptype(), |T| {
                    for (i, &x) in p.as_slice::<T>().iter().enumerate() {
                        if valid.all_true() || valid.value(i) {
                            add(f64::from(x));
                        }
                    }
                });
            }
            _ => unreachable!("floating-point input"),
        }
        let sum = Scalar::primitive(sum, Nullable);
        let next = match self {
            Self::Legacy { .. } | Self::Nullable { .. } => sum,
            Self::SumV2 { .. } => SumV2::partial_from_sum(sum, false)?,
            Self::Mean { .. } => Scalar::struct_(state.dtype().clone(), vec![sum, count.into()]),
            Self::Wide => unreachable!("integer sum"),
        };
        acc.reset();
        acc.combine_partials(&next)
    }
}
