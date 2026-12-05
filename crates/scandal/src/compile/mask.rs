//! Minimal O(K) `ColMask` extraction for filter conjuncts, projections, and aggregates.

use crate::plan::{AggRequest, ColMask, Emit, FieldId, FieldMask};

use super::conjunct::PredicateExpr;

/// Minimal column masks extracted during Stage 1 compilation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueryMasks {
    pub filter_cols: Vec<ColMask>,
    pub project_cols: ColMask,
    pub agg_cols: ColMask,
    pub total_cols: ColMask,
}

impl QueryMasks {
    /// Computes `filter_cols[i]`, `project_cols`, `agg_cols`, and `total_cols` from `conjuncts`
    /// and a `ColMask` + `Emit`.
    #[must_use]
    pub fn compute_for_emit(
        conjuncts: &[PredicateExpr],
        project_cols: ColMask,
        emit: &Emit,
    ) -> Self {
        let mut filter_cols = Vec::with_capacity(conjuncts.len());
        let mut all_ids = Vec::new();
        let mut all_needed = false;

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

        let (effective_project, agg_cols) = match emit {
            Emit::Project(_) => {
                if project_cols.is_all() {
                    all_needed = true;
                } else if let Some(proj_slice) = project_cols.indices() {
                    all_ids.extend_from_slice(proj_slice);
                } else if project_cols.field_masks().is_some() && conjuncts.is_empty() {
                    let empty_agg = ColMask::from_indices(Vec::new());
                    return Self {
                        filter_cols,
                        total_cols: project_cols.clone(),
                        project_cols,
                        agg_cols: empty_agg,
                    };
                } else if project_cols.field_masks().is_some() {
                    all_needed = true;
                }
                (project_cols, ColMask::from_indices(Vec::new()))
            }
            Emit::Aggregate(requests) => {
                let mut agg_masks: Vec<FieldMask> = Vec::new();
                let mut top_ids: Vec<FieldId> = Vec::new();
                let mut all_have_top_id = true;
                for req in requests {
                    for fm in req.referenced_field_masks() {
                        if fm.matches_all() {
                            agg_masks.clear();
                            agg_masks.push(FieldMask::All);
                            all_needed = true;
                            all_have_top_id = false;
                            break;
                        }
                        if !agg_masks.contains(&fm) {
                            agg_masks.push(fm);
                        }
                    }
                    if !req.is_row_count() {
                        if let Some(fid) = req.top_field_id() {
                            top_ids.push(fid);
                        } else {
                            all_have_top_id = false;
                        }
                    }
                }
                if all_have_top_id {
                    all_ids.extend_from_slice(&top_ids);
                } else if !agg_masks.is_empty() && conjuncts.is_empty() {
                    let agg_col_mask = ColMask::from_masks(agg_masks);
                    return Self {
                        filter_cols,
                        project_cols: ColMask::from_indices(Vec::new()),
                        total_cols: agg_col_mask.clone(),
                        agg_cols: agg_col_mask,
                    };
                } else if !agg_masks.is_empty() {
                    all_needed = true;
                }
                let agg_col_mask = if agg_masks.is_empty() {
                    ColMask::from_indices(Vec::new())
                } else {
                    ColMask::from_masks(agg_masks)
                };
                (ColMask::from_indices(Vec::new()), agg_col_mask)
            }
        };

        let total_cols = if all_needed {
            ColMask::all()
        } else {
            ColMask::from_indices(all_ids)
        };

        Self {
            filter_cols,
            project_cols: effective_project,
            agg_cols,
            total_cols,
        }
    }

    /// Computes `QueryMasks` for a projection query (`Emit::Project`).
    #[must_use]
    pub fn compute(conjuncts: &[PredicateExpr], project_cols: ColMask) -> Self {
        let emit = match project_cols.field_masks() {
            Some(fms) => Emit::Project(fms.to_vec()),
            None => Emit::Project(vec![FieldMask::All]),
        };
        Self::compute_for_emit(conjuncts, project_cols, &emit)
    }

    /// Returns the column selector required on surviving rows (`project_cols` for `Emit::Project`,
    /// `agg_cols` for `Emit::Aggregate`).
    #[inline]
    #[must_use]
    pub const fn decode_cols<'a>(&'a self, is_aggregate: bool) -> &'a ColMask {
        if is_aggregate {
            &self.agg_cols
        } else {
            &self.project_cols
        }
    }

    /// Backwards-compatible helper returning the active post-filter decode columns.
    #[must_use]
    pub fn project_and_agg_cols(&self, aggregates: &[AggRequest]) -> ColMask {
        if aggregates.is_empty() {
            self.project_cols.clone()
        } else {
            self.agg_cols.clone()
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
