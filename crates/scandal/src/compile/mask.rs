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
        } else if project_cols.field_masks().is_some()
            && conjuncts.is_empty()
            && aggregates.is_empty()
        {
            return Self {
                filter_cols,
                total_cols: project_cols.clone(),
                project_cols,
            };
        } else if project_cols.field_masks().is_some() {
            all_needed = true;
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

    /// Returns `project_cols` unioned with all columns referenced by `aggregates`.
    #[must_use]
    pub fn project_and_agg_cols(&self, aggregates: &[AggKind]) -> ColMask {
        if aggregates.is_empty() || self.project_cols.is_all() {
            return self.project_cols.clone();
        }
        let mut ids = self
            .project_cols
            .indices()
            .map_or_else(Vec::new, <[FieldId]>::to_vec);
        for agg in aggregates {
            Self::collect_agg_cols(agg, &mut ids);
        }
        ColMask::from_indices(ids)
    }

    fn collect_agg_cols(agg: &AggKind, out: &mut Vec<FieldId>) {
        match agg {
            AggKind::CountStar => {}
            AggKind::Sum { col, .. }
            | AggKind::Min { col, .. }
            | AggKind::Max { col, .. }
            | AggKind::First { col }
            | AggKind::Last { col }
            | AggKind::Custom { col, .. } => out.push(*col),
            AggKind::GroupBy { key_cols, aggs } => {
                out.extend_from_slice(key_cols);
                for inner in aggs {
                    Self::collect_agg_cols(inner, out);
                }
            }
        }
    }

    pub(crate) fn collect_cols_into(expr: &PredicateExpr, out: &mut Vec<FieldId>) {
        Self::collect_cols(expr, out);
    }

    fn collect_cols(expr: &PredicateExpr, out: &mut Vec<FieldId>) {
        match expr {
            PredicateExpr::Literal(_) => {}
            PredicateExpr::Column(id)
            | PredicateExpr::Compare { col: id, .. }
            | PredicateExpr::IsNull(id)
            | PredicateExpr::IsNotNull(id)
            | PredicateExpr::Contains { col: id, .. }
            | PredicateExpr::StartsWith { col: id, .. }
            | PredicateExpr::EndsWith { col: id, .. }
            | PredicateExpr::Fallible { col: id, .. } => out.push(*id),
            PredicateExpr::ColCmp { lhs, rhs, .. } => {
                out.push(*lhs);
                out.push(*rhs);
            }
            PredicateExpr::CustomScalar { cols, .. } => out.extend_from_slice(cols),
            PredicateExpr::CustomPredicate { cols, .. } => out.extend_from_slice(cols),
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
