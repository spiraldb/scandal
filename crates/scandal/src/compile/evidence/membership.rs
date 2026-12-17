//! Shared zone proof for integer lists and runtime membership filters.

use std::fmt::{self, Display, Formatter};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use vortex_array::arrays::{BoolArray, PrimitiveArray};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::expr::BoundExpression;
use vortex_array::kernel::SupportsFn;
use vortex_array::optimizer::kernels::ArrayKernelsExt;
use vortex_array::scalar::ScalarValue;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::scalar_fn::{Arity, ChildName, ExecutionArgs, ScalarFnId, ScalarFnVTable};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray, match_each_integer_ptype};
use vortex_error::{VortexResult, vortex_bail};
use vortex_expr::ScalarFnExprExt;
use vortex_expr::stats::rewrite::StatsRewriteRule;
use vortex_expr::stats::rewrite::helpers::{max, min};
use vortex_expr::stats::session::StatsSessionExt;
use vortex_functions::list_contains::{InList, ListContains, PreparedSet, PreparedSetData};
use vortex_session::VortexSession;
use vortex_session::registry::CachedId;

use super::EvidenceEvaluator;
use crate::kernel::integer::misses_interval;

pub(super) fn register(session: &VortexSession) {
    // Runtime proofs are never serialized. Register only the execution kernel.
    session.kernels().register_scalar_fn(MissesSet);
    let stats = session.stats();
    stats.register_rewrite(Membership(InList.id()));
    stats.register_rewrite(Membership(ListContains.id()));
}

#[derive(Debug)]
struct Membership(ScalarFnId);

impl StatsRewriteRule for Membership {
    fn scalar_fn_id(&self) -> ScalarFnId {
        self.0
    }

    fn falsify(
        &self,
        expr: &BoundExpression,
        session: &VortexSession,
    ) -> VortexResult<Option<BoundExpression>> {
        let (needle, list) = if expr.as_opt::<InList>().is_some() {
            (expr.child(0), expr.child(1))
        } else {
            (expr.child(1), expr.child(0))
        };
        let DType::Primitive(ptype, _) = needle.dtype() else {
            return Ok(None);
        };
        if !ptype.is_int() {
            return Ok(None);
        }
        let Some(list) = list
            .as_opt::<Literal>()
            .or_else(|| list.as_opt::<PreparedSet>().map(PreparedSetData::list))
            .and_then(|list| list.as_list_opt())
            .filter(|list| list.element_dtype().eq_ignore_nullability(needle.dtype()))
        else {
            return Ok(None);
        };
        let Some(elements) = list.element_values() else {
            return Ok(None);
        };
        // Vortex's MAX_LIST_ELEMENT_FALSIFICATIONS (vortex-functions/src/pruning)
        // already checks every key up to 16. Larger lists use just the extrema.
        if elements.len() <= 16 {
            return Ok(None);
        }
        let Some((lo, hi)) = min(needle, session).zip(max(needle, session)) else {
            return Ok(None);
        };

        // Widen all integer widths losslessly, including the full u64 domain.
        let mut keys = Vec::with_capacity(elements.len());
        for element in elements {
            let Some(ScalarValue::Primitive(value)) = element else {
                return Ok(None);
            };
            let Some(key) = value.as_i128() else {
                return Ok(None);
            };
            keys.push(key);
        }
        keys.sort_unstable();
        keys.dedup();
        let options = IntegerSet {
            ptype: *ptype,
            keys: Keys::Literal(keys.into()),
        };
        MissesSet.try_new_bound_expr(options, [lo, hi]).map(Some)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct IntegerSet {
    ptype: PType,
    keys: Keys,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Keys {
    Literal(Arc<[i128]>),
    Runtime(RuntimeSet),
}

// Clones share one immutable snapshot. Different snapshots must never
// reuse a cached proof, even when the two sets have the same extrema.
#[derive(Clone)]
struct RuntimeSet(Arc<dyn Fn(i128, i128) -> bool + Send + Sync>);

impl PartialEq for RuntimeSet {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for RuntimeSet {}

impl Hash for RuntimeSet {
    fn hash<H: Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.0).cast::<()>().hash(state);
    }
}

impl fmt::Debug for RuntimeSet {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("runtime membership")
    }
}

impl EvidenceEvaluator {
    /// Build a Vortex falsification proof for a positive integer membership filter.
    /// The callback receives inclusive, ordered, non-null bounds widened without
    /// loss. Return false only if no key can match. Capture an immutable snapshot
    /// and perform no I/O. A possible match still needs the original row filter.
    pub fn falsify_integer_membership(
        input: &BoundExpression,
        session: &VortexSession,
        may_contain: impl Fn(i128, i128) -> bool + Send + Sync + 'static,
    ) -> VortexResult<Option<BoundExpression>> {
        let DType::Primitive(ptype, _) = input.dtype() else {
            return Ok(None);
        };
        if !ptype.is_int() {
            return Ok(None);
        }
        let Some((lo, hi)) = min(input, session).zip(max(input, session)) else {
            return Ok(None);
        };
        let options = IntegerSet {
            ptype: *ptype,
            keys: Keys::Runtime(RuntimeSet(Arc::new(may_contain))),
        };
        MissesSet.try_new_bound_expr(options, [lo, hi]).map(Some)
    }
}

impl Display for IntegerSet {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match &self.keys {
            Keys::Literal(keys) => write!(f, "{} {:?} keys", keys.len(), self.ptype),
            Keys::Runtime(_) => write!(f, "{:?} runtime keys", self.ptype),
        }
    }
}

#[derive(Clone)]
struct MissesSet;

impl ScalarFnVTable for MissesSet {
    type Options = IntegerSet;

    fn id(&self) -> ScalarFnId {
        static ID: CachedId = CachedId::new("scandal.misses_integer_set");
        *ID
    }

    fn arity(&self, _: &IntegerSet) -> Arity {
        Arity::Exact(2)
    }

    fn child_name(&self, _: &IntegerSet, index: usize) -> ChildName {
        ChildName::from(if index == 0 { "min" } else { "max" })
    }

    fn return_dtype(&self, options: &IntegerSet, args: &[DType]) -> VortexResult<DType> {
        if !matches!(args, [DType::Primitive(lo, _), DType::Primitive(hi, _)] if *lo == options.ptype && lo == hi)
        {
            vortex_bail!("integer membership proof requires matching bounds");
        }
        Ok(DType::Bool(Nullability::NonNullable))
    }

    fn supports(&self, _: SupportsFn<'_>, options: &IntegerSet, args: &[DType]) -> bool {
        self.return_dtype(options, args).is_ok()
    }

    fn execute(
        &self,
        options: &IntegerSet,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let lo = args.get(0)?.execute::<PrimitiveArray>(ctx)?;
        let hi = args.get(1)?.execute::<PrimitiveArray>(ctx)?;
        let lo_valid = lo.validity()?.execute_mask(lo.len(), ctx)?;
        let hi_valid = hi.validity()?.execute_mask(hi.len(), ctx)?;
        match_each_integer_ptype!(options.ptype, |T| {
            let lo = lo.as_slice::<T>();
            let hi = hi.as_slice::<T>();
            Ok(BoolArray::from_iter((0..args.row_count()).map(|i| {
                if !lo_valid.value(i) || !hi_valid.value(i) || lo[i] > hi[i] {
                    return false;
                }
                let (min, max) = (i128::from(lo[i]), i128::from(hi[i]));
                match &options.keys {
                    Keys::Literal(keys) => misses_interval(keys, min, max),
                    Keys::Runtime(set) => !(set.0)(min, max),
                }
            }))
            .into_array())
        })
    }
}
