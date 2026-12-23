//! Compressed streaming partial `GROUP BY` / `DISTINCT` (`ScanEmit::GroupBy`) executed directly
//! inside [`ScandalExec`].

mod partial;

use std::fmt;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use datafusion::common::Result as DFResult;
use datafusion::execution::TaskContext;
use scandal::compile::EvidenceEvaluator;
use scandal::plan::FieldOrdinal;
use vortex_array::dtype::DType;
use vortex_expr::Expression;

pub(super) use self::partial::convert_raw_group_by_record_batch;
use super::aggregate::ScandalAggExpr;
use super::{ScanEmit, ScandalExec, SharedScanState, build_plan_properties};
use crate::expr::OpenTimeDynamicPruning;

/// State carried by [`ScanEmit::GroupBy`] inside [`ScandalExec`].
#[derive(Clone, Debug)]
pub struct GroupByEmit {
    pub(crate) key_exprs: Arc<[Expression]>,
    pub(crate) key_cols: Arc<[Option<FieldOrdinal>]>,
    pub(crate) key_referenced_cols: Arc<[FieldOrdinal]>,
    pub(crate) aggs: Arc<[ScandalAggExpr]>,
}

impl GroupByEmit {
    /// Primary group-by key expression in `table_schema` coordinates.
    #[must_use]
    pub fn key_expr(&self) -> &Expression {
        &self.key_exprs[0]
    }

    /// All group-by key expressions in `table_schema` coordinates.
    #[must_use]
    pub fn key_exprs(&self) -> &[Expression] {
        &self.key_exprs
    }

    /// Lowered partial aggregate expressions (empty for `DISTINCT`).
    #[must_use]
    pub fn aggs(&self) -> &[ScandalAggExpr] {
        &self.aggs
    }

    pub(super) fn fmt_as(&self, scan: &ScandalExec, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ScandalExec: emit=group_by(")?;
        if self.key_exprs.len() == 1 {
            write!(f, "key={}", self.key_exprs[0])?;
        } else {
            write!(f, "keys=[")?;
            for (i, expr) in self.key_exprs.iter().enumerate() {
                if i > 0 {
                    write!(f, ", ")?;
                }
                write!(f, "{expr}")?;
            }
            write!(f, "]")?;
        }
        write!(
            f,
            "), format={}, aggs={}, partitions={}",
            scan.format_names(),
            self.aggs.len(),
            scan.output_partitions(),
        )?;
        if !scan.pushed_predicates().is_empty() {
            write!(f, ", filters={}", scan.pushed_predicates().len())?;
        }
        Ok(())
    }
}

impl ScandalExec {
    /// Builds a `ScanEmit::GroupBy` [`ScandalExec`] over `self`'s table, storage, and predicates.
    #[must_use]
    pub fn with_group_by(
        &self,
        key_exprs: Vec<Expression>,
        key_cols: Vec<Option<FieldOrdinal>>,
        key_referenced_cols: Arc<[FieldOrdinal]>,
        aggs: Vec<ScandalAggExpr>,
        output_schema: SchemaRef,
        output_partitions: usize,
    ) -> Self {
        assert!(
            !key_exprs.is_empty(),
            "ScanEmit::GroupBy requires at least one key"
        );
        assert_eq!(
            key_exprs.len(),
            key_cols.len(),
            "ScanEmit::GroupBy key_exprs and key_cols length mismatch"
        );
        let partitions = output_partitions.max(1);
        let mut next = self.fresh_clone();
        next.limit = None;
        next.traversal = super::Traversal::Unordered;
        next.with_row_address = false;
        next.output_partitions = partitions;
        next.cache = Arc::new(build_plan_properties(&output_schema, partitions));
        next.emit = ScanEmit::GroupBy(Box::new(GroupByEmit {
            key_exprs: key_exprs.into(),
            key_cols: key_cols.into(),
            key_referenced_cols,
            aggs: aggs.into(),
        }));
        next
    }

    pub(super) fn init_group_by_state(
        &self,
        gb: &GroupByEmit,
        task: &TaskContext,
    ) -> DFResult<SharedScanState> {
        let prefer_zone_stats = gb.aggs.iter().all(ScandalAggExpr::prefers_zone_stats);
        let non_null_key_cols: Vec<FieldOrdinal> = gb.key_cols.iter().copied().flatten().collect();
        let key_is_fixed_width = non_null_key_cols.len() == 1
            && self
                .table()
                .plan()
                .dtype()
                .as_struct_fields_opt()
                .and_then(|sf| sf.field_by_index(non_null_key_cols[0].0))
                .is_some_and(|dt| !matches!(dt, DType::Utf8(_) | DType::Binary(_)));
        let pushed_preds = self.pushed_predicates();
        let predicates_support_pruning = pushed_preds.is_empty()
            || pushed_preds.iter().all(|p| {
                p.expr()
                    .bind(self.table().plan().dtype())
                    .ok()
                    .and_then(|b| EvidenceEvaluator::compile_falsify(&b))
                    .is_some()
            });
        let mut zone_cols = Vec::new();
        if key_is_fixed_width && prefer_zone_stats && predicates_support_pruning {
            zone_cols.extend_from_slice(&gb.key_referenced_cols);
            for agg in gb.aggs.iter() {
                agg.collect_referenced_cols(&mut zone_cols);
            }
            zone_cols.sort_unstable();
            zone_cols.dedup();
        }

        let mut extra_dict_cols: Vec<FieldOrdinal> =
            gb.key_cols.iter().copied().flatten().collect();
        extra_dict_cols.sort_unstable();
        extra_dict_cols.dedup();

        let opened = self.open_plan_for_custom_request(
            task,
            &zone_cols,
            &extra_dict_cols,
            self.output_partitions,
            &OpenTimeDynamicPruning::default(),
            |dtype, preds| self.compile_aggregates(dtype, preds, &gb.aggs, &gb.key_exprs),
        )?;

        Ok(SharedScanState::new(
            Arc::new(opened.builder.start()),
            opened.io,
        ))
    }
}
