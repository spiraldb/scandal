//! Use DataFusion's build-side bitmap to exclude zones before the exact hash probe.

use std::any::Any;
use std::sync::{Arc, Once};

use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::joins::HashTableLookupExpr;
use datafusion::physical_plan::joins::key_range_bitmap::KeyRangeBitmap;
use scandal_next::compile::EvidenceEvaluator;
use scandal_next::compile::evidence::IntegerMembership;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar_fn::{ScalarFnId, ScalarFnVTable};
use vortex_arrow::ArrowSessionExt;
use vortex_error::VortexResult;
use vortex_expr::stats::StatsSession;
use vortex_expr::stats::rewrite::StatsRewriteRule;
use vortex_session::{SessionExt, SessionVar, VortexSession};

use super::{DataFusionExprFn, PhysicalColumn, expr_any};

#[derive(Debug, Default)]
struct Registration(Once);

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
        EvidenceEvaluator::register_rules(session);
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
        EvidenceEvaluator::falsify_integer_membership::<Self>(input, session, Arc::clone(bitmap))
    }
}

impl IntegerMembership for HashLookup {
    type Snapshot = KeyRangeBitmap;

    // DataFusion's array map converts all integer widths to u64 with
    // wrapping semantics, including negative signed keys.
    #[allow(clippy::cast_possible_truncation)]
    fn may_contain(bitmap: &KeyRangeBitmap, lo: i128, hi: i128) -> bool {
        bitmap.may_contain_range(lo as u64, hi as u64)
    }
}
