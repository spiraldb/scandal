//! Use DataFusion's build-side bitmap to exclude zones before the exact hash probe.

use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::joins::HashTableLookupExpr;
use scandal_next::condition::MayContain;
use std::sync::Arc;
use vortex_array::expr::BoundExpression;
use vortex_arrow::ArrowSessionExt;
use vortex_session::VortexSession;

use super::{DataFusionExprFn, PhysicalColumn, expr_any};

#[allow(clippy::cast_possible_truncation)]
pub(crate) fn bitmap(expr: &BoundExpression, session: &VortexSession) -> Option<MayContain> {
    let options = expr.as_opt::<DataFusionExprFn>()?;
    if !options.dynamic_hash_lookup {
        return None;
    }
    let lookup = expr_any(&options.expr).downcast_ref::<HashTableLookupExpr>()?;
    let bitmap = Arc::clone(lookup.pruning_bitmap()?);
    let columns = lookup.children();
    let ([column], [input], [field]) = (
        columns.as_slice(),
        expr.children(),
        &options.eval_schema.fields()[..],
    ) else {
        return None;
    };
    // The opaque expression is remapped onto its compact input schema.
    // A cast or another calculation could change the bitmap's key domain.
    let Some(column) = expr_any(column).downcast_ref::<PhysicalColumn>() else {
        return None;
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
        return None;
    }

    // DataFusion maps signed keys to u64 with wrapping semantics.
    Some(Box::new(move |lo, hi| {
        bitmap.may_contain_range(lo as u64, hi as u64)
    }))
}
