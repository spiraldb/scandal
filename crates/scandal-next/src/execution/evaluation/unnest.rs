//! An UNNEST in the terms of rows. A page of the list holds the elements that the element filter
//! keeps. One more test drops the rows that put nothing out, and says how many rows meet a limit.
//! The output repeats the other columns of what is left.
use super::lists::Keep;
use super::*;
use crate::condition::may_fail;
use crate::query::BoundQuery;
use scandal::DynamicExprUpdates;
use scandal::compile::{
    ScanMasks, ScanProgram, apply_bound_rebound, mask::rebind_bound_expr_to_dtype,
};
use scandal::plan::{Emit, UnnestSpec};
use vortex_array::arrays::{
    BoolArray, ConstantArray, PrimitiveArray, StructArray, bool::BoolArrayExt,
    struct_::StructArrayExt,
};
use vortex_array::dtype::{
    DType, Field, FieldMask, FieldName, Nullability::NonNullable, PType, StructFields,
};
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_error::VortexExpect;
use vortex_error::vortex_err;
use vortex_expr::col;

pub(crate) struct Unnest {
    pub column: usize,
    pub test: Option<ConditionId>,
    pub masks: Vec<FieldMask>,
    pub keep: Option<Keep>,
}

/// The place of the row, as a column beside those of the table.
const ROW: &str = "#row";

fn numbered(names: Vec<FieldName>) -> Vec<FieldName> {
    names.into_iter().chain([ROW.into()]).collect()
}

/// The row of each occurrence, in order.
pub(crate) fn places(
    program: &ScanProgram,
    rows: &ArrayRef,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Vec<usize>> {
    let n = rows.len();
    let rows = rows.clone().execute::<StructArray>(ctx)?;
    let row = PrimitiveArray::from_iter(0..n as u64).into_array();
    let fields = rows
        .iter_unmasked_fields()
        .cloned()
        .chain([row])
        .collect::<Vec<_>>();
    let batch = StructArray::try_new(
        numbered(rows.names().iter().cloned().collect()).into(),
        fields,
        n,
        Validity::NonNullable,
    )?
    .into_array();
    let Some(places) = program.unnest_decoded(batch, &RowSet::from_range(0..n as u64), ctx)? else {
        return Ok(vec![]);
    };
    Ok(places
        .execute::<PrimitiveArray>(ctx)?
        .as_slice::<u64>()
        .iter()
        .map(|&i| i as usize)
        .collect())
}

impl BoundQuery {
    pub(super) fn unnest(
        &mut self,
        root: &DType,
        limited: bool,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        let Some((input, Output::Unnest(program))) = &self.projection else {
            return Ok(());
        };
        let spec = program.unnest_spec().unwrap();
        let path = spec.list_path.parts();
        let shares = |i: usize, parts: &[Field]| {
            parts
                .iter()
                .zip(self.columns[i].names())
                .all(|(part, name)| matches!(part,Field::Name(n) if n==name))
        };
        let own = (0..self.projected)
            .find(|&i| self.columns[i].names().len() == path.len() && shares(i, path))
            .ok_or_else(|| vortex_err!("no list to unnest"))?;

        // The same lists, but each occurrence gives its row.
        let fields = root.as_struct_fields();
        let types = fields
            .fields()
            .chain([DType::Primitive(PType::U64, NonNullable)])
            .collect();
        let table = DType::Struct(
            StructFields::new(
                numbered(fields.names().iter().cloned().collect()).into(),
                types,
            ),
            NonNullable,
        );
        let row = UnnestSpec::virtual_row_dtype(&table, &spec.list_path, spec.null_handling)?;
        let mut count = spec.clone();
        count.post_filter = spec
            .post_filter
            .as_ref()
            .map(|post| rebind_bound_expr_to_dtype(post, &row))
            .transpose()?;
        count.projection = col(ROW).bind(&row)?;
        let split = ScanMasks::split_unnest_masks(&count);
        let input = input.map(&|i| {
            split
                .physical_root_masks
                .iter()
                .any(|mask| match mask {
                    FieldMask::All => true,
                    FieldMask::Exact(path) | FieldMask::Prefix(path) => shares(i, path.parts()),
                })
                .then_some(i)
        });
        let fallible = spec
            .element_filter
            .iter()
            .chain(&spec.post_filter)
            .any(may_fail);

        // A filter that can fail waits for the test, which sees only rows that all the others kept.
        // One that takes a null would no longer tell an empty list from one that it emptied.
        let element = UnnestSpec::elem_dtype(root, &spec.list_path)?;
        let wanted = ScanMasks::split_unnest_masks(spec);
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
                        test.clone(),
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
            .into_iter()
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
        let program =
            ScanProgram::compile_emit_with_session(None, Emit::unnest(count), ctx.session());

        // Tests see the whole list, in a column of its own.
        if self
            .conditions
            .iter()
            .any(|c| c.input.columns.contains(&own))
        {
            let at = self.projected;
            self.columns.insert(at, self.columns[own].clone());
            self.demanded += 1;
            for c in self.conditions.iter_mut() {
                c.input = c.input.map(&|i| {
                    Some(if i == own {
                        at
                    } else if i >= at {
                        i + 1
                    } else {
                        i
                    })
                });
            }
        }
        // Empty lists disappear during projection. Counting their occurrences
        // first only pays when a predicate can discard rows or a limit needs
        // the exact output boundary. Otherwise keep the list out of the tests
        // so parent predicates can settle before any elements are decoded.
        let test = (limited || spec.element_filter.is_some() || spec.post_filter.is_some())
            .then(|| self.conditions.expand(input, program, fallible))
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
            Some((_, Output::Unnest(program))) => program.unnest_spec(),
            _ => None,
        }
    }
}

impl Program {
    /// The row of each occurrence that these rows put out. None if every row is one.
    pub(super) fn occurrences(
        &self,
        cols: &[Column],
        span: &Range<u64>,
        rows: &RowSet,
    ) -> VortexResult<Option<Vec<usize>>> {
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
        test.occurrences(&batch, &mut self.ctx.clone()).map(Some)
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
