//! Independent orders on physical columns. Every output partition takes a
//! subsequence of the same ordered handoff, so the proof spans the listing.
use std::sync::Arc;

use crate::{PushedPredicate, ScandalTable};
use arrow_schema::{SchemaRef, SortOptions};
use datafusion::common::{Result, ScalarValue, plan_err};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{
    AcrossPartitions, ConstExpr, EquivalenceProperties, PhysicalSortExpr,
};
use scandal::condition::MembershipClause;
use scandal::plan::{Evidence, FieldOrdinal, FloatOrder, NullsOrder, Plan, Shape, SortDirection};
use vortex_array::VortexSessionExecute;

impl ScandalTable {
    /// Assert a leading key within each file in DataFusion's order, including
    /// null placement. Only available for file readers. Table snapshots supply
    /// their own order evidence. File boundaries still require resident bounds.
    ///
    /// ScanDAL also infers independent orders from resident metadata. Parquet
    /// supplies the leading scalar key of a row group for integer, UTF-8,
    /// binary, decimal, date and timestamp fields with sound bounds. Vortex
    /// supplies ascending sorted fields where nulls can be ruled out. Every
    /// run must agree on direction and null placement. Equal boundaries fit.
    pub fn with_sort_order(mut self, column: &str, options: SortOptions) -> Result<Self> {
        if !self.files().is_file_listing() {
            return plan_err!("a per-file order requires a file reader");
        }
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
        column: impl Fn(usize) -> Option<usize>,
        predicates: &[PushedPredicate],
    ) -> Result<EquivalenceProperties> {
        let mut eq = EquivalenceProperties::new(Arc::clone(&output));
        for slot in 0..output.fields().len() {
            let Some(index) = column(slot) else { continue };
            if index == self.0.schema.fields().len() {
                // The virtual address increases across directory lanes.
                eq.add_ordering([PhysicalSortExpr::new_default(Arc::new(Column::new(
                    output.field(slot).name(),
                    slot,
                )))]);
                continue;
            }
            let declared = self.3.filter(|(i, _)| *i == index).map(|(_, order)| order);
            if let Some(options) = self.order(&self.0.plan, FieldOrdinal(index), declared) {
                eq.add_ordering([PhysicalSortExpr {
                    expr: Arc::new(Column::new(output.field(slot).name(), slot)),
                    options,
                }]);
            }
        }
        for filter in predicates.iter().filter(|p| !p.has_residual()) {
            let bound = filter.bind(self.0.plan.dtype()).map_err(crate::to_df)?;
            for clause in MembershipClause::extract_all(&bound) {
                let [value] = clause.literals.as_slice() else {
                    continue;
                };
                let Some(slot) =
                    (0..output.fields().len()).find(|&i| column(i) == Some(clause.column.0))
                else {
                    continue;
                };
                let field = output.field(slot);
                // Equality can match both signed zeros. Sorting distinguishes them.
                if value.dtype().is_float() || field.data_type().is_nested() {
                    continue;
                }
                let literal = crate::exec::aggregate::output_scalar(
                    &mut self.0.session.create_execution_ctx(),
                    Some(value),
                    field.data_type(),
                )
                .ok();
                eq.add_constants([ConstExpr::new(
                    Arc::new(Column::new(field.name(), slot)),
                    AcrossPartitions::Uniform(literal),
                )])?;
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
        if declared.is_some() && self.files().len() == 1 {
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
            // The ordinary listing has exactly one direct child per file.
            let options = declared.or_else(|| self.order(child, field, None))?;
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
