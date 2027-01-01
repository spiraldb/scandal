//! An UNNEST in the terms of rows. A page of the list holds the elements that the element filter
//! keeps. One more test drops the rows that put nothing out, and says how many rows meet a limit.
//! The output repeats the other columns of what is left.
use super::lists::Keep;
use super::*;
use crate::condition::{is_dynamic, may_fail};
use crate::query::BoundQuery;
use vortex_array::ExecutionCtx;
use vortex_array::dtype::{Field, FieldMask};

pub(crate) struct Unnest {
    pub column: usize,
    pub masks: Vec<FieldMask>,
    pub keep: Option<Keep>,
}

impl Unnest {
    fn element_masks(masks: &[FieldMask]) -> Vec<FieldMask> {
        masks
            .iter()
            .map(|mask| {
                let below = match mask {
                    FieldMask::All => vec![],
                    FieldMask::Exact(path) | FieldMask::Prefix(path) => path.parts().to_vec(),
                };
                FieldMask::Exact(
                    [Field::ElementType]
                        .into_iter()
                        .chain(below)
                        .collect::<Vec<_>>()
                        .into(),
                )
            })
            .collect()
    }
}

impl BoundQuery {
    pub(super) fn unnest(&mut self, limited: bool, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        let Output::Unnest(spec) = self.output() else {
            return Ok(());
        };
        let own = spec.column;
        let fallible = spec
            .element_filter
            .iter()
            .chain(spec.post_filter.iter().flatten())
            .any(may_fail)
            || spec.dynamic;

        // A filter that can fail waits for the test, which sees only rows that all the others kept.
        // One that takes a null would no longer tell an empty list from one that it emptied.
        let wanted = &spec.masks;
        let keep = match &spec.element_filter {
            Some(test) if !may_fail(test) && !is_dynamic(test) && !spec.null_passes(ctx)? => {
                Some(Keep::new(
                    spec.predicates()?.clone(),
                    wanted.elem_filter_masks.clone(),
                    &wanted.elem_total_masks,
                    &spec.element,
                ))
            }
            _ => None,
        };
        let masks = Unnest::element_masks(&wanted.elem_total_masks);

        // Projection already drops empty lists and applies the element filter.
        // If the list is the only output input, expanding it to parent numbers
        // first cannot save any sibling reads. Preserve limit and error order.
        if limited
            || fallible
            || spec.post_filter.is_some()
            || self.projected > 1 && spec.element_filter.is_some()
        {
            self.conditions.expand(spec.count.clone(), fallible)?;
        }
        self.unnest = Some(Unnest {
            column: own,
            masks,
            keep,
        });
        Ok(())
    }

    /// What the tests and the output read of a column. The length of a list and whether it is null
    /// come without its elements.
    pub(super) fn wanted(&self, column: usize, cap: u64) -> lists::Wanted<'_> {
        let field = &self.columns[column];
        if !field.dtype.is_list() || self.deletes && column + 1 == self.columns.len() {
            return vec![FieldMask::All].into();
        }
        let mut exprs: Vec<_> = self.conditions.iter().map(|c| c.expr()).collect();
        match self.output() {
            Output::Project(expr) => exprs.push(expr),
            Output::Aggregate { keys, requests } => {
                exprs.extend(keys.iter().chain(requests.iter().filter_map(|r| r.input())));
            }
            Output::Unnest(spec) => {
                let Some(unnest) = &self.unnest else {
                    return vec![FieldMask::All].into();
                };
                if let Some(sibling) = spec.siblings.iter().find(|s| s.column == column) {
                    return Unnest::element_masks(&sibling.masks).into();
                }
                if column == unnest.column {
                    let limit = (spec.siblings.is_empty()
                        && cap != u64::MAX
                        && field.nullable_parents().next().is_none()
                        && self.conditions.len() == 1
                        && self.rows.is_none()
                        && spec.null_handling.is_drop()
                        && spec.post_filter.is_none()
                        && (spec.element_filter.is_none() || unnest.keep.is_some()))
                    .then_some(cap);
                    return lists::Wanted {
                        masks: unnest.masks.clone(),
                        keep: unnest.keep.as_ref(),
                        limit,
                        ..Default::default()
                    };
                }
                // The name of the list means the element there.
                if field.path != self.columns[unnest.column].path {
                    exprs.extend(spec.post_filter.iter().flatten().chain(&spec.projection))
                }
            }
        }
        exprs
            .into_iter()
            .flat_map(|expr| field.wanted_by(expr))
            .collect::<Vec<_>>()
            .into()
    }
}
