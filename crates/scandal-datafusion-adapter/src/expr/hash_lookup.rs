//! Use DataFusion's build-side bitmap to exclude zones before the exact hash probe.

use std::any::Any;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Once};

use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::joins::HashTableLookupExpr;
use datafusion::physical_plan::joins::key_range_bitmap::KeyRangeBitmap;
use vortex_array::arrays::BoolArray;
use vortex_array::dtype::{DType, Nullability};
use vortex_array::expr::BoundExpression;
use vortex_array::kernel::SupportsFn;
use vortex_array::optimizer::kernels::ArrayKernelsExt;
use vortex_array::scalar_fn::{Arity, ChildName, ExecutionArgs, ScalarFnId, ScalarFnVTable};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_arrow::{ArrowSessionExt, ExecuteArrowExt};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_expr::ScalarFnExprExt;
use vortex_expr::stats::StatsSession;
use vortex_expr::stats::rewrite::StatsRewriteRule;
use vortex_expr::stats::rewrite::helpers::{max, min};
use vortex_session::registry::CachedId;
use vortex_session::{SessionExt, SessionVar, VortexSession};

use super::{DataFusionExprFn, PhysicalColumn, expr_any};

#[derive(Clone, Debug, Default)]
struct Registration(Arc<Once>);

impl SessionVar for Registration {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

pub(crate) fn register(session: &VortexSession) {
    let Some(stats) = session.get_opt::<StatsSession>() else {
        return;
    };
    session.get::<Registration>().0.call_once(|| {
        session.kernels().register_scalar_fn(BitmapMiss);
        stats.register_rewrite(HashLookup);
    });
}

#[derive(Debug)]
struct HashLookup;

impl StatsRewriteRule for HashLookup {
    fn scalar_fn_id(&self) -> ScalarFnId {
        DataFusionExprFn.id()
    }

    fn is_cacheable(&self) -> bool {
        // The original opaque expression owns the join's hash tables.
        false
    }

    fn falsify(
        &self,
        expr: &BoundExpression,
        session: &VortexSession,
    ) -> VortexResult<Option<BoundExpression>> {
        let options = expr.as_::<DataFusionExprFn>();
        if !options.dynamic_hash_lookup {
            return Ok(None);
        }
        let Some(lookup) = expr_any(&options.expr).downcast_ref::<HashTableLookupExpr>() else {
            return Ok(None);
        };
        let Some(bitmap) = lookup.pruning_bitmap() else {
            return Ok(None);
        };
        let columns = lookup.children();
        let ([column], [input], [field]) = (
            columns.as_slice(),
            expr.children(),
            &options.eval_schema.fields()[..],
        ) else {
            return Ok(None);
        };
        // The opaque expression is remapped onto its compact input schema.
        // A cast or another calculation could change the bitmap's key domain.
        let Some(column) = expr_any(column).downcast_ref::<PhysicalColumn>() else {
            return Ok(None);
        };
        if column.index() != 0
            || column.name() != field.name()
            || !field.data_type().is_integer()
            || !input.dtype().is_int()
            || !session
                .arrow()
                .from_arrow_field(field)
                .is_ok_and(|dtype| dtype.eq_ignore_nullability(input.dtype()))
        {
            return Ok(None);
        }
        let Some((lo, hi)) = min(input, session).zip(max(input, session)) else {
            return Ok(None);
        };
        BitmapMiss
            .try_new_bound_expr(Bitmap(Arc::clone(bitmap)), [lo, hi])
            .map(Some)
    }
}

#[derive(Clone)]
struct Bitmap(Arc<KeyRangeBitmap>);

impl PartialEq for Bitmap {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for Bitmap {}

impl Hash for Bitmap {
    fn hash<H: Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.0).hash(state);
    }
}

impl fmt::Display for Bitmap {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("key_range_bitmap")
    }
}

impl fmt::Debug for Bitmap {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

#[derive(Clone)]
struct BitmapMiss;

impl ScalarFnVTable for BitmapMiss {
    type Options = Bitmap;

    fn id(&self) -> ScalarFnId {
        static ID: CachedId = CachedId::new("scandal.df.hash_bitmap_miss");
        *ID
    }

    fn arity(&self, _: &Bitmap) -> Arity {
        Arity::Exact(2)
    }

    fn child_name(&self, _: &Bitmap, index: usize) -> ChildName {
        ChildName::from(if index == 0 { "min" } else { "max" })
    }

    fn return_dtype(&self, _: &Bitmap, args: &[DType]) -> VortexResult<DType> {
        if !matches!(args, [lo, hi] if lo.is_int() && lo.eq_ignore_nullability(hi)) {
            vortex_bail!("hash bitmap pruning requires matching integer bounds");
        }
        Ok(DType::Bool(Nullability::NonNullable))
    }

    fn supports(&self, _: SupportsFn<'_>, options: &Bitmap, args: &[DType]) -> bool {
        self.return_dtype(options, args).is_ok()
    }

    fn execute(
        &self,
        bitmap: &Bitmap,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let lo = args.get(0)?.execute_arrow(None, ctx)?;
        let hi = args.get(1)?.execute_arrow(None, ctx)?;
        let ordered = arrow_ord::cmp::lt_eq(&lo, &hi)
            .map_err(|e| vortex_err!("cannot compare hash bitmap bounds: {e}"))?;
        let hits = bitmap.0.may_contain_ranges(lo.as_ref(), hi.as_ref());
        Ok(BoolArray::from_iter(
            ordered
                .iter()
                .zip(hits.iter())
                .map(|pair| matches!(pair, (Some(true), Some(false)))),
        )
        .into_array())
    }
}
