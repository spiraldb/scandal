use crate::expr::{convert_table_expr, expr_contains_opaque};
use arrow_schema::DataType;
use datafusion::common::Result as DFResult;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::projection::ProjectionExpr;
use datafusion::physical_expr::utils::{collect_columns, reassign_expr_columns};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::{ProjectionExec, all_columns};
use rustc_hash::FxHashSet;
use std::sync::Arc;
use vortex_array::dtype::DType;
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_arrow::ArrowSessionExt;
use vortex_expr::{BoundExpression, col, pack};
use vortex_session::VortexSession;
#[derive(Clone, Debug)]
pub struct ProjectEmit {
    /// Original DataFusion `ProjectionExec` wrapping the `ScanEmit::Columns` view of this scan,
    /// kept for output properties, statistics, filter remapping, and downstream rule inspection.
    pub(crate) projection: Arc<ProjectionExec>,
    pub(crate) expr: BoundExpression,
}

impl ProjectEmit {
    pub fn new(projection: ProjectionExec, expr: BoundExpression) -> Self {
        Self {
            projection: Arc::new(projection),
            expr,
        }
    }

    pub fn expression(&self) -> &BoundExpression {
        &self.expr
    }

    fn bits(dtype: &DataType) -> Option<usize> {
        match dtype {
            DataType::Boolean => Some(1),
            DataType::FixedSizeBinary(n) => usize::try_from(*n).ok()?.checked_mul(8),
            _ => dtype.primitive_width().map(|n| n * 8),
        }
    }

    /// Bind independent output slots. Raw inputs of residuals keep their names so
    /// DataFusion can reassign their indices after the scan schema changes.
    pub fn push(
        projection: &ProjectionExec,
        dtype: &DType,
        session: &VortexSession,
        build: impl FnOnce(ProjectionExec, BoundExpression) -> DFResult<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
        if all_columns(projection.expr()) {
            return Ok(None);
        }
        let input = projection.input().schema();
        let output = projection.schema();
        let mut names = FxHashSet::default();
        let mut raw = Vec::new();
        let mut pushed = Vec::new();
        let mut residual = projection.expr().to_vec();
        for (i, item) in projection.expr().iter().enumerate() {
            let field = output.field(i);
            if let Some(expr) = convert_table_expr(&item.expr, &input, session)?
                && (!field.data_type().is_nested() || expr.is::<GetItem>())
                && !expr_contains_opaque(&expr)
                && let Ok(expected) = session.arrow().from_arrow_field(field)
                && expr
                    .return_dtype(dtype)
                    .is_ok_and(|dt| dt.eq_ignore_nullability(&expected))
            {
                pushed.push((i, item.clone(), expr));
            } else {
                for col in collect_columns(&item.expr) {
                    if names.insert(col.name().to_owned()) {
                        raw.push(col);
                    }
                }
            }
        }
        // A result replaces one slot. Count only inputs that can
        // disappear, excluding direct outputs and inputs of residuals.
        // Keeping an expression can make another input necessary too.
        let direct: FxHashSet<_> = pushed
            .iter()
            .filter_map(|(_, item, _)| item.expr.downcast_ref::<Column>().map(Column::index))
            .collect();
        loop {
            let before = raw.len();
            pushed.retain(|(i, item, _)| {
                let Some(width) = Self::bits(output.field(*i).data_type()) else {
                    return true;
                };
                if item.expr.is::<Column>() {
                    return true;
                }
                let inputs = collect_columns(&item.expr);
                if inputs.is_empty()
                    || inputs.iter().any(|c| {
                        Self::bits(input.field(c.index()).data_type())
                            .is_none_or(|bits| bits > width)
                    })
                {
                    return true;
                }
                let freed = inputs
                    .iter()
                    .filter(|c| !direct.contains(&c.index()) && !names.contains(c.name()));
                if freed.take(2).count() > 1 {
                    return true;
                }
                for col in inputs {
                    if names.insert(col.name().to_owned()) {
                        raw.push(col);
                    }
                }
                false
            });
            if raw.len() == before {
                break;
            }
        }
        if pushed.iter().all(|(_, item, _)| item.expr.is::<Column>()) {
            return Ok(None);
        }
        // A residual and a direct output can share the same input slot.
        pushed.retain(|(_, item, _)| {
            !item
                .expr
                .downcast_ref::<Column>()
                .is_some_and(|c| names.contains(c.name()))
        });
        raw.sort_by_key(Column::index);
        let mut items = Vec::new();
        let mut fields = Vec::new();
        for column in raw {
            let name = column.name().to_owned();
            fields.push((name.clone(), col(name.as_str())));
            items.push(ProjectionExpr::new(Arc::new(column), name));
        }
        let mut partial = pushed.len() != residual.len();
        for (i, mut item, expr) in pushed {
            while !names.insert(item.alias.clone()) {
                partial = true;
                item.alias.push('_');
            }
            residual[i].expr = Arc::new(Column::new(&item.alias, items.len()));
            fields.push((item.alias.clone(), expr));
            items.push(item);
        }
        let Ok(expr) = pack(fields, dtype.nullability()).bind(dtype) else {
            return Ok(None);
        };
        if !partial {
            return build(projection.clone(), expr).map(Some);
        }
        let inner = ProjectionExec::try_new(items, Arc::clone(projection.input()))?;
        let schema = inner.schema();
        for item in &mut residual {
            item.expr = reassign_expr_columns(Arc::clone(&item.expr), &schema)?;
        }
        let scan = build(inner, expr)?;
        Ok(Some(Arc::new(
            ProjectionExec::try_new_with_schema_metadata(residual, scan, &output)?,
        )))
    }

    /// Underlying DataFusion [`ProjectionExec`].
    #[must_use]
    pub fn df_projection(&self) -> &Arc<ProjectionExec> {
        &self.projection
    }
}
