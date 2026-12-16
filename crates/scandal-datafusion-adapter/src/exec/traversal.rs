//! Best-first traversal is a scheduling hint.

use std::sync::Arc;

use arrow_schema::SortOptions;
use scandal::format::{ScanRequirements, ZoneRankingHint};
use scandal::operator::scan::ScanOrder;
use scandal::plan::FieldOrdinal;

use super::{ScandalExec, build_plan_properties_with_orderings, certified_orderings_for};

#[derive(Clone, Debug)]
pub(super) enum Traversal {
    Unordered,
    BestFirst(FieldOrdinal, SortOptions),
}

impl Traversal {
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
    pub(crate) fn order_mode(&self) -> ScanOrder {
        if self.output_partitions == 1
            && matches!(self.traversal, Traversal::Unordered)
            && self.table.plan().physical_ordering().is_some()
        {
            ScanOrder::RowOrdered
        } else {
            ScanOrder::Unordered
        }
    }

    pub(crate) fn can_attach_zone_sort(&self) -> bool {
        matches!(self.traversal, Traversal::Unordered)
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
        let p = output_partitions.max(1);
        if p != next.output_partitions {
            next.output_partitions = p;
            let orderings = certified_orderings_for(
                &next.table,
                &next.projected_schema,
                p,
                next.order_mode(),
            );
            next.cache = Arc::new(build_plan_properties_with_orderings(
                &next.projected_schema,
                p,
                orderings,
            ));
        }
        next
    }
}
