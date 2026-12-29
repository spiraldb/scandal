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

#[cfg(test)]
mod tests {
    use super::super::opaque::physical_expr_options;
    use super::*;
    use arrow_array::{ArrayRef, Int32Array};
    use arrow_schema::{DataType, Field, Schema};
    use datafusion::common::ScalarValue;
    use datafusion::physical_plan::joins::{
        Map, SeededRandomState, join_hash_map::JoinHashMapU32, key_range_bitmap::KeyRangeBitmap,
    };
    use scandal_next::{
        FieldOrdinal,
        condition::{Advice, Conditions, InclusiveUpper, Zone, ZoneTable},
    };
    use vortex_array::{
        ExecutionCtx,
        dtype::{DType, Nullability, PType},
    };
    use vortex_expr::{ScalarFnExprExt, col};

    #[test]
    fn bitmap_rejects_only_known_gaps_across_signed_zero() -> Result<(), Box<dyn std::error::Error>>
    {
        let limit = 1_000_000;
        let keys: ArrayRef = Arc::new(Int32Array::from(vec![-limit, limit]));
        let bits = KeyRangeBitmap::try_new(
            &keys,
            &ScalarValue::Int32(Some(-limit)),
            &ScalarValue::Int32(Some(limit)),
            2,
        )
        .unwrap();
        let probe: Arc<dyn PhysicalExpr> = Arc::new(HashTableLookupExpr::new(
            vec![Arc::new(PhysicalColumn::new("a", 0))],
            SeededRandomState::with_seed(1),
            None,
            vec![Some(Arc::new(Map::HashMap(Box::new(
                JoinHashMapU32::with_capacity(2),
            ))))],
            "probe".into(),
            Some(Arc::new(bits)),
        )?);
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]));
        let mut options = physical_expr_options(
            &probe,
            &schema,
            &Arc::from([0usize]),
            Arc::new(Field::new("hit", DataType::Boolean, true)),
            DType::Bool(Nullability::Nullable),
        )
        .unwrap();
        options.dynamic_hash_lookup = true;
        let ty = DType::Primitive(PType::I32, Nullability::Nullable);
        let root = DType::struct_([("a", ty.clone())], Nullability::NonNullable);
        let expr = DataFusionExprFn.try_new_bound_expr(options, [col("a").bind(&root)?])?;
        let hint = Advice::new(expr)?.with_integer_lookup(bitmap);
        let conditions = Conditions::compile(&root, None, &[hint])?;
        let mut ctx = ExecutionCtx::new(crate::new_scandal_session());
        let zones = [
            (-limit - 1, Some(-limit)),
            (-100, Some(100)),
            (limit, Some(limit + 1)),
            (0, None),
        ]
        .map(|(lo, hi)| Zone {
            min: Some(lo.into()),
            upper: hi.map(|v| InclusiveUpper(v.into())),
            ..Zone::default()
        });
        let table = ZoneTable::from_zones(ty, [2, 4, 6, 8].into(), &zones, &mut ctx)?;
        let proof = conditions.iter().next().unwrap().prove(
            0..8,
            &[(&FieldOrdinal(0).into(), &table)],
            &mut ctx,
        )?;
        for row in 0..8 {
            assert_eq!(proof.permits(row, true), !(2..4).contains(&row));
            assert!(proof.permits(row, false));
        }
        Ok(())
    }
}
