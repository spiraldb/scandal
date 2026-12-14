//! Best-first traversal is a scheduling hint. Ordered traversal promises a
//! physical output order to DataFusion and must retain its segment boundaries.

use std::sync::Arc;

use arrow_schema::{Schema, SortOptions};
use datafusion::common::{DataFusionError, Result as DFResult};
use datafusion::physical_expr::LexOrdering;
use scandal::format::{LayoutRequirements, OrderedScanRequirement, ZoneRankingHint};
use scandal::operator::scan::ScanOrder;
use scandal::plan::FieldId;

use super::{ScandalExec, build_plan_properties, build_plan_properties_with_ordering};
use crate::expr::rebind_columns;

#[derive(Clone, Debug)]
pub(super) enum Traversal {
    Unordered,
    BestFirst(FieldId, SortOptions),
    Ordered(OrderedScanSpec),
}

#[derive(Clone, Debug)]
pub(super) struct OrderedScanSpec {
    mode: ScanOrder,
    lead_col: FieldId,
    fine_zones: bool,
    segment_rows: Option<Arc<[u64]>>,
    output_ordering: LexOrdering,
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
        mut zone_cols: Vec<FieldId>,
        row_address: bool,
    ) -> LayoutRequirements {
        let mut requirements = LayoutRequirements {
            row_address,
            ..LayoutRequirements::default()
        };
        if let Self::Ordered(spec) = self {
            zone_cols.push(spec.lead_col);
            requirements.ordered = Some(OrderedScanRequirement {
                column: spec.lead_col,
                descending: spec.output_ordering.first().options.descending,
                verify_within_zones: spec.segment_rows.is_some(),
                fine_zones: spec.fine_zones,
            });
        }
        zone_cols.sort_unstable();
        zone_cols.dedup();
        requirements.dynamic_zone_cols = zone_cols;
        requirements
    }

    pub(super) fn segment_rows(&self) -> Option<&[u64]> {
        match self {
            Self::Ordered(spec) => spec.segment_rows.as_deref(),
            _ => None,
        }
    }

    pub(super) fn rebind(
        &mut self,
        schema: &Schema,
        slot: impl Fn(usize) -> Option<usize>,
    ) -> DFResult<()> {
        if let Self::Ordered(spec) = self {
            let mut keys = Vec::with_capacity(spec.output_ordering.len());
            for key in spec.output_ordering.iter() {
                let mut key = key.clone();
                key.expr = rebind_columns(&key.expr, schema, &slot)?;
                keys.push(key);
            }
            spec.output_ordering = LexOrdering::new(keys)
                .ok_or_else(|| DataFusionError::Plan("Ordered scan requires a sort key".into()))?;
        }
        Ok(())
    }
}

impl ScandalExec {
    /// Optional best-first Top-K zone ordering. This does not order the output.
    #[must_use]
    pub const fn zone_sort_order(&self) -> Option<(FieldId, SortOptions)> {
        match self.traversal {
            Traversal::BestFirst(column, options) => Some((column, options)),
            _ => None,
        }
    }

    /// Output order requested from the scan engine.
    #[must_use]
    pub const fn order_mode(&self) -> ScanOrder {
        match &self.traversal {
            Traversal::Ordered(spec) => spec.mode,
            _ => ScanOrder::Unordered,
        }
    }

    /// Physical output ordering promised to DataFusion after sort elimination.
    #[must_use]
    pub fn output_ordering(&self) -> Option<&LexOrdering> {
        match &self.traversal {
            Traversal::Ordered(spec) => Some(&spec.output_ordering),
            _ => None,
        }
    }

    pub(crate) fn can_attach_zone_sort(&self) -> bool {
        matches!(self.traversal, Traversal::Unordered)
            && self.limit.is_none()
            && !self.has_deletes()
    }

    /// Configures best-first traversal when the scan can still be reordered.
    #[must_use]
    pub fn with_zone_sort_order(self, col: FieldId, options: SortOptions) -> Self {
        self.clone_with_zone_sort_order(col, options)
    }

    /// Clones the scan with a best-first hint when it can still be reordered.
    #[must_use]
    pub fn clone_with_zone_sort_order(&self, col: FieldId, options: SortOptions) -> Self {
        self.clone_with_zone_sort_and_partitions(col, options, self.output_partitions)
    }

    /// Retains the original traversal and partitioning if a fetch or physical
    /// ordering already constrains which rows the scan must return.
    #[must_use]
    pub fn clone_with_zone_sort_and_partitions(
        &self,
        col: FieldId,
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
            next.cache = Arc::new(build_plan_properties(&next.projected_schema, p));
        }
        next
    }

    /// Replaces a sort with a single ordered output stream. When a segment
    /// still needs sorting, only its consumer can safely truncate the result.
    #[must_use]
    pub(crate) fn clone_with_ordered_scan(
        &self,
        order_mode: ScanOrder,
        lead_col: FieldId,
        fine_zones: bool,
        segment_rows: Option<Arc<[u64]>>,
        output_ordering: LexOrdering,
        limit: Option<usize>,
    ) -> Self {
        debug_assert!(matches!(
            order_mode,
            ScanOrder::RowOrdered | ScanOrder::Reverse
        ));
        debug_assert!(self.limit.is_none());
        let mut next = self.fresh_clone();
        next.output_partitions = 1;
        next.cache = Arc::new(build_plan_properties_with_ordering(
            &next.projected_schema,
            1,
            Some(&output_ordering),
        ));
        next.traversal = Traversal::Ordered(OrderedScanSpec {
            mode: order_mode,
            lead_col,
            fine_zones,
            segment_rows,
            output_ordering,
        });
        next.limit = limit.filter(|_| next.can_limit_output());
        next
    }
}
