//! Best-first traversal is a scheduling hint.

use std::sync::Arc;

use arrow_schema::{DataType, Field as ArrowField, Schema, SchemaRef, SortOptions};
use datafusion::common::ScalarValue;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{AcrossPartitions, ConstExpr, LexOrdering, PhysicalSortExpr};
use datafusion::physical_plan::PlanProperties;
use scandal::compile::MembershipClause;
use scandal::format::{ScanRequirements, ZoneRankingHint};
use scandal::kernel::{NullsOrder, SortDirection};
use scandal::operator::scan::ScanOrder;
use scandal::plan::{ColumnOrdering, FieldOrdinal};
use vortex_array::arrays::ConstantArray;
use vortex_array::scalar::Scalar;
use vortex_array::{IntoArray, VortexSessionExecute};
use vortex_arrow::ExecuteArrowExt;
use vortex_session::VortexSession;

use super::stream::build_plan_properties_with_ordering;
use super::{ScanEmit, ScandalExec, ScandalTable};
use crate::expr::PushedPredicate;

#[derive(Clone, Debug)]
pub(super) enum Traversal {
    Unordered,
    BestFirst(FieldOrdinal, SortOptions),
}

impl Traversal {
    #[expect(clippy::too_many_arguments)]
    pub(super) fn properties(
        &self,
        table: &ScandalTable,
        schema: &Schema,
        projected: &SchemaRef,
        projection: &[usize],
        pushed_predicates: &[PushedPredicate],
        session: &VortexSession,
        partitions: usize,
    ) -> Arc<PlanProperties> {
        let ordering = if partitions == 1 && matches!(self, Self::Unordered) {
            table
                .plan()
                .physical_ordering()
                .and_then(|keys| Self::project_ordering(schema, projection, keys))
        } else {
            None
        };
        let constants = extract_exact_predicate_constants(
            table.plan().dtype(),
            pushed_predicates,
            projected,
            projection,
            session,
        );
        Arc::new(build_plan_properties_with_ordering(
            projected, partitions, ordering, constants,
        ))
    }

    fn project_ordering(
        schema: &Schema,
        projection: &[usize],
        keys: Vec<ColumnOrdering>,
    ) -> Option<LexOrdering> {
        // Only the contiguous leading keys survive. Resolve in the table first
        // so a virtual row address cannot stand in for a missing physical key.
        LexOrdering::new(keys.into_iter().map_while(|key| {
            let ordinal = schema.index_of(&key.column).ok()?;
            let slot = projection.iter().position(|&idx| idx == ordinal)?;
            Some(PhysicalSortExpr {
                expr: Arc::new(Column::new(&key.column, slot)),
                options: SortOptions {
                    descending: key.order.direction == SortDirection::Descending,
                    nulls_first: key.order.nulls == NullsOrder::First,
                },
            })
        }))
    }

    pub(super) fn zone_hint(&self) -> Option<ZoneRankingHint> {
        let Self::BestFirst(column, options) = self else {
            return None;
        };
        Some(ZoneRankingHint {
            column: *column,
            descending: options.descending,
            nulls_first: options.nulls_first,
        })
    }

    pub(super) fn requirements(
        &self,
        mut zone_cols: Vec<FieldOrdinal>,
        row_address: bool,
    ) -> ScanRequirements {
        let mut requirements = ScanRequirements {
            row_address,
            ..ScanRequirements::default()
        };
        zone_cols.sort_unstable();
        zone_cols.dedup();
        requirements.dynamic_zone_cols = zone_cols;
        requirements
    }
}

impl ScandalExec {
    /// Optional best-first Top-K zone ordering. This does not order the output.
    #[must_use]
    pub const fn zone_sort_order(&self) -> Option<(FieldOrdinal, SortOptions)> {
        match self.traversal {
            Traversal::BestFirst(column, options) => Some((column, options)),
            _ => None,
        }
    }

    /// Output order requested from the scan engine.
    #[must_use]
    pub fn order_mode(&self) -> ScanOrder {
        let ordered = match &self.emit {
            ScanEmit::Columns => self.cache.output_ordering().is_some(),
            ScanEmit::Project(proj) => proj
                .source_columns()
                .is_some_and(|src| src.cache.output_ordering().is_some()),
            ScanEmit::Unnest(_) | ScanEmit::GroupBy(_) | ScanEmit::Aggregate(_) => false,
        };
        if ordered {
            ScanOrder::RowOrdered
        } else {
            ScanOrder::Unordered
        }
    }

    pub(super) fn try_refresh_properties(&mut self) -> datafusion::common::Result<()> {
        match &self.emit {
            ScanEmit::Columns => {
                self.cache = self.traversal.properties(
                    &self.table,
                    &self.table_schema,
                    &self.projected_schema,
                    &self.projection,
                    &self.pushed_predicates,
                    &self.vortex_session,
                    self.output_partitions,
                );
            }
            ScanEmit::Project(_) => {
                let columns = Arc::new(self.as_columns_scan());
                if let ScanEmit::Project(proj) = &mut self.emit {
                    self.cache = proj.sync_with_columns(columns)?;
                }
            }
            ScanEmit::Unnest(_) | ScanEmit::GroupBy(_) | ScanEmit::Aggregate(_) => {}
        }
        Ok(())
    }

    pub(super) fn refresh_properties(&mut self) {
        let _ = self.try_refresh_properties();
    }

    pub(crate) fn can_attach_zone_sort(&self) -> bool {
        matches!(self.emit, ScanEmit::Columns | ScanEmit::Project(_))
            && matches!(self.traversal, Traversal::Unordered)
            && self.order_mode() == ScanOrder::Unordered
            && self.limit.is_none()
            && !self.has_deletes()
    }

    /// Configures best-first traversal when the scan can still be reordered.
    #[must_use]
    pub fn with_zone_sort_order(self, col: FieldOrdinal, options: SortOptions) -> Self {
        self.clone_with_zone_sort_order(col, options)
    }

    /// Clones the scan with a best-first hint when it can still be reordered.
    #[must_use]
    pub fn clone_with_zone_sort_order(&self, col: FieldOrdinal, options: SortOptions) -> Self {
        self.clone_with_zone_sort_and_partitions(col, options, self.output_partitions)
    }

    /// Retains the original traversal and partitioning if a fetch or physical
    /// ordering already constrains which rows the scan must return.
    #[must_use]
    pub fn clone_with_zone_sort_and_partitions(
        &self,
        col: FieldOrdinal,
        options: SortOptions,
        output_partitions: usize,
    ) -> Self {
        let mut next = self.fresh_clone();
        if !self.can_attach_zone_sort() {
            return next;
        }
        next.traversal = Traversal::BestFirst(col, options);
        next.output_partitions = output_partitions.max(1);
        next.refresh_properties();
        next
    }
}

/// Extracts exact single-value equality constants (`col = non_null_lit` / `col IN (lit)`) from
/// pushed predicates without residual filters so DataFusion's `EquivalenceProperties` can simplify
/// downstream sorts, groupings, and join orderings.
fn extract_exact_predicate_constants(
    table_dtype: &vortex_array::dtype::DType,
    pushed_predicates: &[PushedPredicate],
    projected_schema: &Schema,
    projection: &[usize],
    session: &VortexSession,
) -> Vec<ConstExpr> {
    if pushed_predicates.is_empty() || projection.is_empty() {
        return Vec::new();
    }
    let mut ctx = None;
    let mut out = Vec::new();
    let mut seen_slots = Vec::new();
    for pred in pushed_predicates {
        if pred.has_residual() {
            continue;
        }
        let Ok(bound) = pred.bind(table_dtype) else {
            continue;
        };
        for clause in MembershipClause::extract_all(&bound) {
            let [scalar] = clause.literals.as_slice() else {
                continue;
            };
            if scalar.is_null() {
                continue;
            }
            for (slot, &tbl_idx) in projection.iter().enumerate() {
                if tbl_idx != clause.column.0 || seen_slots.contains(&slot) {
                    continue;
                }
                let Some(field) = projected_schema.fields().get(slot) else {
                    continue;
                };
                // Float `ZerosEqual` treats `-0.0 == +0.0`, so `x = 0.0` does not guarantee
                // bit-identical constant values across rows.
                if is_ambiguous_float_constant(field.data_type(), scalar) {
                    continue;
                }
                let exec_ctx = ctx.get_or_insert_with(|| session.create_execution_ctx());
                if let Some(sv) = vortex_scalar_to_df(scalar, field.as_ref(), exec_ctx) {
                    seen_slots.push(slot);
                    out.push(ConstExpr::new(
                        Arc::new(Column::new(field.name(), slot)),
                        AcrossPartitions::Uniform(Some(sv)),
                    ));
                }
            }
        }
    }
    out
}

fn is_ambiguous_float_constant(dt: &DataType, scalar: &Scalar) -> bool {
    match dt {
        DataType::Float16 => true,
        DataType::Float32 => scalar
            .as_primitive_opt()
            .and_then(|p| p.as_::<f32>())
            .is_none_or(|v| v == 0.0 || v.is_nan()),
        DataType::Float64 => scalar
            .as_primitive_opt()
            .and_then(|p| p.as_::<f64>())
            .is_none_or(|v| v == 0.0 || v.is_nan()),
        _ => false,
    }
}

fn vortex_scalar_to_df(
    scalar: &Scalar,
    field: &ArrowField,
    ctx: &mut vortex_array::ExecutionCtx,
) -> Option<ScalarValue> {
    let arr = ConstantArray::new(scalar.clone(), 1)
        .into_array()
        .execute_arrow(Some(field), ctx)
        .ok()?;
    let sv = ScalarValue::try_from_array(&arr, 0).ok()?;
    if sv.data_type() == *field.data_type() {
        Some(sv)
    } else {
        sv.cast_to(field.data_type()).ok()
    }
}

#[cfg(test)]
mod tests {
    use arrow_schema::{DataType, Field, Schema, SortOptions};
    use datafusion::physical_expr::expressions::Column;
    use scandal::plan::{ColumnOrdering, SortOrder};

    use super::Traversal;

    #[test]
    fn projected_order_stops_at_missing_key_and_uses_output_slots() -> Result<(), &'static str> {
        let schema = Schema::new(
            ["a", "b", "c"]
                .map(|name| Field::new(name, DataType::Int32, true))
                .to_vec(),
        );
        let keys = || {
            ["a", "b", "c"]
                .map(|name| ColumnOrdering {
                    column: name.to_string(),
                    order: SortOrder::ascending_sql(),
                })
                .to_vec()
        };
        assert!(Traversal::project_ordering(&schema, &[1, 2], keys()).is_none());
        let Some(order) = Traversal::project_ordering(&schema, &[2, 0, 0], keys()) else {
            return Err("missing leading sort key");
        };
        assert_eq!(order.len(), 1);
        assert_eq!(
            order[0].expr.downcast_ref::<Column>().map(Column::index),
            Some(1)
        );
        assert_eq!(
            order[0].options,
            SortOptions {
                descending: false,
                nulls_first: false
            }
        );
        Ok(())
    }
}
