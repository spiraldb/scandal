//! An UNNEST in the terms of rows. A page of the list holds the elements that the element filter
//! keeps. One more test drops the rows that put nothing out, and says how many rows meet a limit.
//! The output repeats the other columns of what is left.
use super::lists::Keep;
use super::*;
use crate::DynamicExprUpdates;
use crate::compile::apply_bound_rebound;
use crate::condition::may_fail;
use crate::plan::UnnestSpec;
use crate::query::BoundQuery;
use vortex_array::arrays::{BoolArray, ConstantArray, bool::BoolArrayExt};
use vortex_array::dtype::{Field, FieldMask};
use vortex_array::scalar::Scalar;
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_error::VortexExpect;

pub(crate) struct Unnest {
    pub column: usize,
    pub test: Option<ConditionId>,
    pub masks: Vec<FieldMask>,
    pub keep: Option<Keep>,
}

impl BoundQuery {
    pub(super) fn unnest(&mut self, limited: bool, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        let Some((_, Output::Unnest(program))) = &self.projection else {
            return Ok(());
        };
        let spec = &program.spec;
        let own = program.column;
        let fallible = spec
            .element_filter
            .iter()
            .chain(&spec.post_filter)
            .any(may_fail);

        // A filter that can fail waits for the test, which sees only rows that all the others kept.
        // One that takes a null would no longer tell an empty list from one that it emptied.
        let element = UnnestSpec::element(&self.columns[own].dtype)?;
        let wanted = &program.masks;
        let keep = match &spec.element_filter {
            Some(test) if !may_fail(test) && DynamicExprUpdates::new(test).is_none() => {
                let null = ConstantArray::new(Scalar::null(element.as_nullable()), 1).into_array();
                let taken = !spec.null_handling.is_drop()
                    && apply_bound_rebound(null, test)?
                        .execute::<BoolArray>(ctx)?
                        .to_mask_fill_null_false(ctx)?
                        .true_count()
                        > 0;
                (!taken).then(|| {
                    Keep::new(
                        program.predicates.clone(),
                        wanted.elem_filter_masks.clone(),
                        &wanted.elem_total_masks,
                        &element,
                    )
                })
            }
            _ => None,
        };
        let masks = wanted
            .elem_total_masks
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
            .collect();

        // Projection already drops empty lists and applies the element filter.
        // If the list is the only output input, expanding it to parent numbers
        // first cannot save any sibling reads. Preserve limit and error order.
        let test = (limited
            || fallible
            || spec.post_filter.is_some()
            || self.projected > 1 && spec.element_filter.is_some())
        .then(|| {
            self.conditions
                .expand(program.count.clone(), program.clone(), fallible)
        })
        .transpose()?;
        self.unnest = Some(Unnest {
            column: own,
            test,
            masks,
            keep,
        });
        Ok(())
    }

    pub(super) fn spec(&self) -> Option<&UnnestSpec> {
        match &self.projection {
            Some((_, Output::Unnest(program))) => Some(&program.spec),
            _ => None,
        }
    }
}

impl Program {
    /// Cumulative output lengths for the packed parents of a limited expansion.
    pub(super) fn output_ends(
        &self,
        cols: &[Column],
        span: &Range<u64>,
        rows: &RowSet,
    ) -> VortexResult<Option<Vec<u64>>> {
        let Some(unnest) = &self.query.unnest else {
            return Ok(None);
        };
        let test = self
            .query
            .conditions
            .get(unnest.test.vortex_expect("limited expansion"));
        let batch = test
            .input
            .build(rows.len() as usize, |col| selected(&cols[col], span, rows))?;
        let Some((_, Output::Unnest(expansion))) = &self.query.projection else {
            unreachable!()
        };
        expansion.ends(batch, &mut self.ctx.clone()).map(Some)
    }
}

impl crate::query::BoundQuery {
    /// What the tests and the output read of a column. The length of a list and whether it is null
    /// come without its elements.
    pub(super) fn wanted(&self, column: usize, cap: u64) -> lists::Wanted<'_> {
        let field = &self.columns[column];
        if !field.dtype.is_list() || self.deletes && column + 1 == self.columns.len() {
            return vec![FieldMask::All].into();
        }
        let mut exprs: Vec<_> = self.conditions.iter().map(|c| c.expr()).collect();
        match &self.projection {
            Some((_, crate::query::Output::Project(expr))) => exprs.push(expr),
            Some((_, crate::query::Output::Aggregate { keys, requests })) => {
                exprs.extend(keys.iter().chain(requests.iter().filter_map(|r| r.input())));
            }
            _ => {}
        }
        if let Some(unnest) = &self.unnest {
            if column == unnest.column {
                let spec = self.spec().unwrap();
                let limit = (cap != u64::MAX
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
                    membership: None,
                    lengths: false,
                    validity_only: false,
                };
            }
            // The name of the list means the element there.
            if field.path != self.columns[unnest.column].path {
                let spec = self.spec().unwrap();
                exprs.extend(spec.post_filter.iter().chain([&spec.projection]))
            }
        }
        exprs
            .into_iter()
            .flat_map(|expr| field.wanted_by(expr))
            .collect::<Vec<_>>()
            .into()
    }
}
