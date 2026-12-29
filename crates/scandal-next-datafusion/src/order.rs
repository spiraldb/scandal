//! Independent orders on physical columns. Every output partition takes a
//! subsequence of the same ordered handoff, so the proof spans the listing.
use std::sync::Arc;

use arrow_schema::{SchemaRef, SortOptions};
use datafusion::common::{Result, ScalarValue, plan_err};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{
    AcrossPartitions, ConstExpr, EquivalenceProperties, PhysicalSortExpr,
};
use scandal_next::plan::{
    CompareOperator, Directory, Evidence, FieldOrdinal, FloatOrder, NullsOrder, Plan, Shape,
    SortDirection,
};
use vortex_array::VortexSessionExecute;
use vortex_array::scalar_fn::builtin::{compare::Compare, get_item::GetItem, literal::Literal};
use vortex_expr::forms::conjuncts;

use crate::{NextTable, PushedPredicate};

impl NextTable {
    /// Assert a leading key within each file in DataFusion's order, including
    /// null placement. File boundaries still require resident bounds.
    pub fn with_sort_order(mut self, column: &str, options: SortOptions) -> Result<Self> {
        let index = self.0.schema.index_of(column)?;
        if self.0.schema.field(index).data_type().is_nested() {
            return plan_err!("expected a scalar sort column");
        }
        self.3 = Some((index, options));
        Ok(self)
    }

    pub(crate) fn properties(
        &self,
        output: SchemaRef,
        projection: &[usize],
        predicates: &[PushedPredicate],
    ) -> Result<EquivalenceProperties> {
        let mut eq = EquivalenceProperties::new(Arc::clone(&output));
        for (slot, &index) in projection.iter().enumerate() {
            let declared = self.3.filter(|(i, _)| *i == index).map(|(_, order)| order);
            if let Some(options) = self.order(&self.0.plan, FieldOrdinal(index), declared) {
                eq.add_ordering([PhysicalSortExpr {
                    expr: Arc::new(Column::new(output.field(slot).name(), slot)),
                    options,
                }]);
            }
        }
        for filter in predicates.iter().filter(|p| !p.has_residual()) {
            for expr in conjuncts(filter.expr()) {
                if let Some(cmp) = expr.as_opt::<Compare>()
                    && cmp.operator() == CompareOperator::Eq
                    && let [a, b] = expr.children()
                {
                    let (col, value) = if a.is::<Literal>() { (b, a) } else { (a, b) };
                    if value.as_opt::<Literal>().is_some_and(|v| !v.is_null())
                        && let Some(name) = col.as_opt::<GetItem>()
                        && col.child(0).is_root()
                        && let Ok(slot) = output.index_of(name.as_ref())
                    {
                        eq.add_constants([ConstExpr::new(
                            Arc::new(Column::new(output.field(slot).name(), slot)),
                            AcrossPartitions::Uniform(None),
                        )])?;
                    }
                }
            }
        }
        Ok(eq)
    }

    fn order(
        &self,
        plan: &Plan,
        field: FieldOrdinal,
        declared: Option<SortOptions>,
    ) -> Option<SortOptions> {
        let plan = resident(plan)?;
        let column = self.0.schema.field(field.0);
        let directory = matches!(plan.shape(), Shape::Concat { row_ends, .. } if row_ends.first() == Some(&Directory::STRIDE));
        if !directory && declared.is_some() {
            return declared;
        }
        for offer in plan.evidence() {
            let key = match offer {
                Evidence::Sorted(key) => *key,
                Evidence::FieldOrder(get) => get(field)?,
                _ => continue,
            };
            if key.field != field || key.comparator != FloatOrder::TotalOrder {
                continue;
            }
            if key.nulls.is_none()
                && column.is_nullable()
                && !plan
                    .resident_zones(field, &self.0.session)?
                    .null_counts()?
                    .iter()
                    .all(|n| *n == Some(0))
            {
                return None;
            }
            return Some(SortOptions {
                descending: key.direction == SortDirection::Descending,
                nulls_first: key.nulls == Some(NullsOrder::First),
            });
        }
        let Shape::Concat { row_ends, .. } = plan.shape() else {
            return None;
        };
        let mut order = None;
        let mut last: Option<ScalarValue> = None;
        for i in 0..row_ends.len() {
            let child = plan.get(i).ok()?;
            let child = resident(&child)?;
            if child.rows() == 0 {
                continue;
            }
            let options = self.order(child, field, declared)?;
            if order.replace(options).is_some_and(|prior| prior != options) {
                return None;
            }
            if row_ends.len() == 1 {
                break;
            }
            let zones = child.resident_zones(field, &self.0.session)?;
            let stats = Self::summarize(&zones, column, &mut self.0.session.create_execution_ctx());
            let nulls = if column.is_nullable() {
                *stats.null_count.get_value()? as u64
            } else {
                0
            };
            let mut first = stats.min_value.get_value();
            let mut end = stats.max_value.get_value();
            if options.descending {
                std::mem::swap(&mut first, &mut end);
            }
            let all_null = nulls == child.rows();
            let first = if all_null || nulls > 0 && options.nulls_first {
                &ScalarValue::Null
            } else {
                first?
            };
            let end = if all_null || nulls > 0 && !options.nulls_first {
                &ScalarValue::Null
            } else {
                end?
            };
            if let Some(previous) = last {
                let fits = match (previous.is_null(), first.is_null()) {
                    (true, true) => true,
                    (true, false) => options.nulls_first,
                    (false, true) => !options.nulls_first,
                    (false, false) if options.descending => &previous >= first,
                    (false, false) => &previous <= first,
                };
                if !fits {
                    return None;
                }
            }
            last = Some(end.clone());
        }
        order
    }
}

// Deletion preserves a subsequence. Never resolve an unopened footer.
fn resident(plan: &Plan) -> Option<&Plan> {
    match plan.shape() {
        Shape::Unopened(cell) => resident(cell.resident()?),
        Shape::Deletes { child, .. } => resident(child),
        _ => Some(plan),
    }
}
