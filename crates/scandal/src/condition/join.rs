//! A complete set of build keys is a necessary condition on each matching probe.
//! Only the producer owns the unfinished set. Cancellation drops it unpublished.
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, OnceLock, Weak};

use vortex_array::arrays::{BoolArray, PrimitiveArray};
use vortex_array::dtype::{DType, Nullability};
use vortex_array::kernel::SupportsFn;
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::BitBufferMut;
use vortex_error::{VortexResult, vortex_ensure};
use vortex_expr::{and, col, gt_eq, lit, lt_eq, or};
use vortex_functions::dynamic_expression::DynamicExpressionSource;
use vortex_functions::expr::{dynamic_expression, is_null};
use vortex_mask::Mask;
use vortex_session::registry::CachedId;

use super::Advice;
use crate::kernel::dict_filter::eval_codes_mask;
use crate::plan::{
    Arity, BoundExpression, ChildName, ExecutionArgs, ScalarFnExprExt, ScalarFnId, ScalarFnVTable,
};

/// One publisher and any number of probes, confined to a single collection.
#[derive(Debug, Clone, Default)]
pub struct JoinFilter(Arc<OnceLock<Summary>>);

#[derive(Debug)]
enum Summary {
    Empty,
    Set(Keys),
    Range(i128, i128),
}

impl JoinFilter {
    pub fn advice(&self, field: &str, root: &DType) -> VortexResult<Advice> {
        let expr = dynamic_expression(Arc::new(self.clone()), vec![col(field)]).bind(root)?;
        vortex_ensure!(
            expr.child(0).dtype().is_int(),
            "expected an integer join key"
        );
        Advice::new(expr)
    }

    /// Spend at most the estimated size of one build key column on a direct
    /// address table. Outliers can lose precision, never exclude a match.
    pub fn build(&self, rows: u64, available: usize) -> JoinKeys {
        JoinKeys {
            filter: Arc::downgrade(&self.0),
            available,
            rows,
            bits: Some(BitBufferMut::new_unset(0)),
            low: i128::MAX,
            high: i128::MIN,
        }
    }
}

pub struct JoinKeys {
    filter: Weak<OnceLock<Summary>>,
    available: usize,
    rows: u64,
    bits: Option<BitBufferMut>,
    low: i128,
    high: i128,
}

impl JoinKeys {
    /// Once every probe has closed, further collection cannot save work.
    pub fn needed(&self) -> bool {
        self.filter.strong_count() != 0
    }

    /// Feed non-null keys from one batch. Null probes always survive, including
    /// when the host compares nulls equal or uses a composite join key.
    pub fn extend<T: Into<i128> + Copy + Ord>(&mut self, values: impl Iterator<Item = T> + Clone) {
        let mut bounds = values.clone();
        let Some(first) = bounds.next() else { return };
        let (low, high) = bounds.fold((first, first), |(lo, hi), x| (lo.min(x), hi.max(x)));
        let (low, high) = (low.into(), high.into());
        self.low = self.low.min(low);
        self.high = self.high.max(high);
        let limit = self
            .rows
            .saturating_mul(size_of::<T>() as u64)
            .min(self.available as u64)
            .saturating_mul(8);
        if low < 0 || high >= i128::from(limit) || high >= usize::MAX as i128 {
            self.bits = None;
        }
        if let Some(bits) = &mut self.bits {
            let len = high as usize + 1;
            if len > bits.len() {
                bits.append_n(false, len - bits.len());
            }
            for value in values {
                bits.set(value.into() as usize);
            }
        }
    }

    /// The host calls this only on successful exhaustion, never on drop.
    pub fn finish(self) {
        let Some(filter) = self.filter.upgrade() else {
            return;
        };
        let summary = if self.high < self.low {
            Summary::Empty
        } else if let Some(bits) = self.bits {
            Summary::Set(Keys(Arc::new(Mask::from_buffer(bits.freeze()))))
        } else {
            Summary::Range(self.low, self.high)
        };
        let _ = filter.set(summary);
    }
}

impl fmt::Display for JoinFilter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("join keys")
    }
}

impl DynamicExpressionSource for JoinFilter {
    fn generation(&self) -> u64 {
        u64::from(self.0.get().is_some())
    }

    fn current(&self, scope: &DType) -> VortexResult<BoundExpression> {
        let key = col("0");
        let test = match self.0.get() {
            None => return lit(true).bind(scope),
            Some(Summary::Empty) => lit(false),
            Some(Summary::Set(keys)) => Contains.new_expr(keys.clone(), [key.clone()]),
            Some(Summary::Range(lo, hi)) => {
                let dtype = key.return_dtype(scope)?.as_nonnullable();
                let bound = |v: i128| {
                    let value = if v < 0 {
                        Scalar::from(i64::try_from(v)?)
                    } else {
                        Scalar::from(u64::try_from(v)?)
                    };
                    value.cast(&dtype).map(lit)
                };
                and(
                    gt_eq(key.clone(), bound(*lo)?),
                    lt_eq(key.clone(), bound(*hi)?),
                )
            }
        };
        or(test, is_null(key)).bind(scope)
    }
}

// An integer key is a code into the build mask. Use the same gather as a
// dictionary predicate, sharing the mask across pages and probe columns.
#[derive(Debug, Clone)]
struct Contains;

#[derive(Debug, Clone)]
struct Keys(Arc<Mask>);

impl PartialEq for Keys {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}
impl Eq for Keys {}
impl Hash for Keys {
    fn hash<H: Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.0).hash(state)
    }
}
impl fmt::Display for Keys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} keys", self.0.true_count())
    }
}

impl ScalarFnVTable for Contains {
    type Options = Keys;

    fn id(&self) -> ScalarFnId {
        static ID: CachedId = CachedId::new("scandal.join_keys");
        *ID
    }
    fn arity(&self, _: &Keys) -> Arity {
        Arity::Exact(1)
    }
    fn child_name(&self, _: &Keys, _: usize) -> ChildName {
        "key".into()
    }
    fn return_dtype(&self, _: &Keys, args: &[DType]) -> VortexResult<DType> {
        vortex_ensure!(args[0].is_int(), "expected integer codes");
        Ok(DType::Bool(Nullability::NonNullable))
    }
    fn supports(&self, _: SupportsFn<'_>, _: &Keys, args: &[DType]) -> bool {
        args[0].is_int()
    }
    fn is_infallible(&self, _: &Keys) -> bool {
        true
    }
    fn execute(
        &self,
        keys: &Keys,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        // Probe keys can be negative or outside the build domain. They
        // require a checked gather even when the build mask is all true.
        let probes = args.get(0)?.execute::<PrimitiveArray>(ctx)?;
        let hits = eval_codes_mask(probes.as_ref(), &keys.0, ctx)?;
        Ok(BoolArray::from(hits.into_bit_buffer()).into_array())
    }
}
