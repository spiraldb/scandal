mod partial;
use datafusion::common::Result as DFResult;
use scandal_next::plan::Emit;
use std::sync::Arc;
use vortex_array::dtype::DType;
use vortex_expr::Expression;

pub use self::partial::convert_raw_group_by_record_batch;
use super::aggregate::ScandalAggExpr;
#[derive(Clone, Debug)]
pub struct GroupByEmit {
    pub(crate) key_exprs: Arc<[Expression]>,

    pub(crate) aggs: Arc<[ScandalAggExpr]>,
}

impl GroupByEmit {
    /// Group locally on each DISTINCT input too. Repeated local keys remain
    /// legal partials, including when two distinct sets overlap differently.
    pub fn bind_with_distinct_keys(&self, dtype: &DType) -> DFResult<Emit> {
        if !self
            .aggs
            .iter()
            .any(|a| matches!(a, ScandalAggExpr::DistinctKey { .. }))
        {
            return AggregateEmit::bind(dtype, &self.aggs, &self.key_exprs);
        }
        let mut keys = self.key_exprs.to_vec();
        let mut measures = Vec::new();
        for agg in self.aggs.iter() {
            if let ScandalAggExpr::DistinctKey { expr, .. } = agg {
                keys.push(expr.clone());
            } else {
                measures.push(agg.clone());
            }
        }
        AggregateEmit::bind(dtype, &measures, &keys)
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
}
use super::AggregateEmit;
