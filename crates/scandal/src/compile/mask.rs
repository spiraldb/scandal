//! Minimal O(K) `ColMask` extraction for filter conjuncts, projections, and aggregates.

use crate::plan::{ColMask, FieldId};

use super::blueprint::AggKind;
use super::conjunct::PredicateExpr;

/// Minimal column masks extracted during Stage 1 compilation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueryMasks {
    pub filter_cols: Vec<ColMask>,
    pub project_cols: ColMask,
    pub total_cols: ColMask,
}

impl QueryMasks {
    /// Computes `filter_cols[i]`, `project_cols`, and `total_cols` from `conjuncts`, `project_cols`, and `aggregates`.
    #[must_use]
    pub fn compute(
        conjuncts: &[PredicateExpr],
        project_cols: ColMask,
        aggregates: &[AggKind],
    ) -> Self {
        let mut filter_cols = Vec::with_capacity(conjuncts.len());
        let mut all_ids = Vec::new();
        let mut all_needed = project_cols.is_all();

        for c in conjuncts {
            let mut ids = Vec::new();
            Self::collect_cols(c, &mut ids);
            let mask = ColMask::from_indices(ids);
            if let Some(slice) = mask.indices() {
                all_ids.extend_from_slice(slice);
            } else {
                all_needed = true;
            }
            filter_cols.push(mask);
        }

        if let Some(proj_slice) = project_cols.indices() {
            all_ids.extend_from_slice(proj_slice);
        }

        for agg in aggregates {
            Self::collect_agg_cols(agg, &mut all_ids);
        }

        let total_cols = if all_needed {
            ColMask::all()
        } else {
            ColMask::from_indices(all_ids)
        };

        Self {
            filter_cols,
            project_cols,
            total_cols,
        }
    }

    fn collect_agg_cols(agg: &AggKind, out: &mut Vec<FieldId>) {
        match agg {
            AggKind::CountStar => {}
            AggKind::Sum { col, .. }
            | AggKind::Min { col, .. }
            | AggKind::Max { col, .. }
            | AggKind::First { col }
            | AggKind::Last { col } => out.push(*col),
            AggKind::GroupBy { key_cols, aggs } => {
                out.extend_from_slice(key_cols);
                for inner in aggs {
                    Self::collect_agg_cols(inner, out);
                }
            }
        }
    }

    fn collect_cols(expr: &PredicateExpr, out: &mut Vec<FieldId>) {
        match expr {
            PredicateExpr::Literal(_) | PredicateExpr::Exists => {}
            PredicateExpr::Column(id)
            | PredicateExpr::Compare { col: id, .. }
            | PredicateExpr::IsNull(id)
            | PredicateExpr::IsNotNull(id)
            | PredicateExpr::Contains { col: id, .. }
            | PredicateExpr::Fallible { col: id, .. } => out.push(*id),
            PredicateExpr::And(children) => {
                for child in children {
                    Self::collect_cols(child, out);
                }
            }
            PredicateExpr::Or(lhs, rhs) => {
                Self::collect_cols(lhs, out);
                Self::collect_cols(rhs, out);
            }
            PredicateExpr::Not(inner) => Self::collect_cols(inner, out),
        }
    }
}
