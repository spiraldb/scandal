//! Best-first traversal is a scheduling hint.

use std::sync::Arc;

use arrow_schema::{Schema, SchemaRef, SortOptions};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
use datafusion::physical_plan::PlanProperties;
use scandal::format::{ScanRequirements, ZoneRankingHint};
use scandal::kernel::{NullsOrder, SortDirection};
use scandal::operator::scan::ScanOrder;
use scandal::plan::{ColumnOrdering, FieldOrdinal};

use super::stream::build_plan_properties_with_ordering;
use super::{ScandalExec, ScandalTable};

#[derive(Clone, Debug)]
pub(super) enum Traversal {
    Unordered,
    BestFirst(FieldOrdinal, SortOptions),
}

impl Traversal {
    pub(super) fn properties(
        &self,
        table: &ScandalTable,
        schema: &Schema,
        projected: &SchemaRef,
        projection: &[usize],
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
        Arc::new(build_plan_properties_with_ordering(
            projected, partitions, ordering,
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
        if self.cache.output_ordering().is_some() {
            ScanOrder::RowOrdered
        } else {
            ScanOrder::Unordered
        }
    }

    pub(super) fn refresh_properties(&mut self) {
        self.cache = self.traversal.properties(
            &self.table,
            &self.table_schema,
            &self.projected_schema,
            &self.projection,
            self.output_partitions,
        );
    }

    pub(crate) fn can_attach_zone_sort(&self) -> bool {
        matches!(self.traversal, Traversal::Unordered)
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
