//! Lists in a page. Pages count rows. The offsets are a column like any other, and the elements are
//! rows of their own, known once the offsets of the selected rows are.
use super::pages::Arrived;
use super::*;
use scandal::compile::apply_bound_rebound;
use scandal_next_list::{Mapping, boundaries};
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{BoolArray, ConstantArray, ListArray, PrimitiveArray, StructArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, Field, FieldMask, Nullability::NonNullable, PType};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{Canonical, ExecutionCtx, IntoArray};
use vortex_error::vortex_err;

/// What is wanted below a field, of what is wanted here. Nothing is wanted without a mask.
fn below(wanted: &[FieldMask], field: &Field) -> Vec<FieldMask> {
    wanted
        .iter()
        .filter_map(|mask| match mask {
            FieldMask::All => Some(FieldMask::All),
            FieldMask::Exact(path) | FieldMask::Prefix(path) => match path.parts().split_first() {
                None => Some(FieldMask::All),
                Some((first, rest)) => (first == field).then(|| {
                    if rest.is_empty() {
                        FieldMask::All
                    } else {
                        FieldMask::Exact(rest.to_vec().into())
                    }
                }),
            },
        })
        .collect()
}

/// What a take reads below a column, and the elements that it keeps of its lists.
#[derive(Clone, Default)]
pub(crate) struct Wanted<'a> {
    pub masks: Vec<FieldMask>,
    pub keep: Option<&'a Keep>,
    limit: Option<u64>,
    pub lengths: bool,
    pub membership: Option<&'a Membership>,
}
impl From<Vec<FieldMask>> for Wanted<'_> {
    fn from(masks: Vec<FieldMask>) -> Self {
        Self {
            masks,
            ..Self::default()
        }
    }
}
/// A filter of elements, the fields it reads and those that only elements it keeps need.
pub(crate) struct Keep {
    test: BoundExpression,
    reads: Vec<FieldMask>,
    rest: Vec<FieldMask>,
}

impl Keep {
    pub fn new(
        test: BoundExpression,
        reads: Vec<FieldMask>,
        all: &[FieldMask],
        element: &DType,
    ) -> Self {
        let rest = match element.as_struct_fields_opt() {
            None => {
                if reads.is_empty() {
                    all.to_vec()
                } else {
                    vec![]
                }
            }
            // A field is read in one go, so one that lacks a part comes whole.
            Some(fields) => fields
                .names()
                .iter()
                .flat_map(|name| {
                    let field = Field::Name(name.clone());
                    let (seen, needed) = (below(&reads, &field), below(all, &field));
                    let covered =
                        seen.contains(&FieldMask::All) || needed.iter().all(|m| seen.contains(m));
                    needed
                        .into_iter()
                        .filter(move |_| !covered)
                        .map(move |mask| {
                            let mut path = vec![field.clone()];
                            if let FieldMask::Exact(rest) = mask {
                                path.extend_from_slice(rest.parts())
                            }
                            FieldMask::Exact(path.into())
                        })
                })
                .collect(),
        };
        Self { test, reads, rest }
    }
}

/// Stands for values that no expression looks at, so that types stay whole.
fn unread(dtype: &DType, rows: u64) -> ArrayRef {
    ConstantArray::new(Scalar::default_value(dtype), rows as usize).into_array()
}

fn numbers(array: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<PrimitiveArray> {
    array
        .cast(DType::Primitive(PType::U64, NonNullable))?
        .execute(ctx)
}

impl Arrived<'_> {
    pub(super) fn fields(
        &self,
        plan: &ColumnPlan,
        base: u64,
        rows: &RowSet,
        wanted: &Wanted<'_>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        let schema = plan.dtype().as_struct_fields();
        let count = rows
            .intersect(&RowSet::from_range(base..base + plan.rows()))
            .len();
        let mut fields = vec![];
        for (i, name) in schema.names().iter().enumerate() {
            let wanted = below(&wanted.masks, &Field::Name(name.clone()));
            fields.push(if wanted.is_empty() {
                Some(unread(&schema.field_by_index(i).unwrap(), count))
            } else {
                self.chunk(&plan.field(i)?, base, rows, &wanted.into(), ctx)?
            });
        }
        let Some(fields) = fields.into_iter().collect::<Option<Vec<_>>>() else {
            return Ok(None);
        };
        Ok(Some(
            StructArray::try_new(
                schema.names().clone(),
                fields,
                count as usize,
                Validity::NonNullable,
            )?
            .into_array(),
        ))
    }

    pub(super) fn elements(
        &self,
        plan: &Arc<ColumnPlan>,
        rows: &RowSet,
        wanted: Vec<FieldMask>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        if wanted.is_empty() {
            return Ok(Some(unread(plan.dtype(), rows.len())));
        }
        self.chunk(plan, 0, rows, &wanted.into(), ctx)
    }

    /// Only count a page toward the limit when no later test can discard a hit.
    /// Ordinary offsets put distinct elements in delivery order. Views need the
    /// occurrence mapping and are left to the normal prefix decision.
    fn passing(
        &self,
        plan: &Arc<ColumnPlan>,
        rows: &RowSet,
        keep: &Keep,
        limit: Option<u64>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<(RowSet, ArrayRef)>> {
        let mut kept = vec![];
        let mut arrays = vec![];
        let mut remaining = limit.unwrap_or(u64::MAX);
        for page in element_pages(plan, rows, limit.is_some()) {
            if remaining == 0 {
                break;
            }
            let Some(seen) = self.elements(plan, &page, keep.reads.clone(), ctx)? else {
                return Ok(None);
            };
            let hits = apply_bound_rebound(seen.clone(), &keep.test)?
                .execute::<BoolArray>(ctx)?
                .to_mask_fill_null_false(ctx)?;
            let passing = page
                .try_intersect_by_rank(&hits)?
                .delivery_prefix(remaining, false);
            if passing.is_empty() {
                continue;
            }
            remaining -= passing.len();
            arrays.push(seen.filter(hits)?.slice(0..passing.len() as usize)?);
            kept.push(passing);
        }
        let values = match arrays.len() {
            0 => empty(plan.dtype()),
            1 => arrays.pop().unwrap(),
            _ => vortex_array::arrays::ChunkedArray::try_new(arrays, plan.dtype().clone())?
                .into_array(),
        };
        Ok(Some((RowSet::union_all(kept), values)))
    }

    /// The flags hide what the offsets of a null list say.
    pub(super) fn lists(
        &self,
        plan: &ColumnPlan,
        valid: Option<&Arc<ColumnPlan>>,
        base: u64,
        rows: &RowSet,
        wanted: &Wanted<'_>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        let Shape::List {
            offsets,
            elements,
            sizes,
        } = plan.shape()
        else {
            unreachable!()
        };
        let own = rows
            .intersect(&RowSet::from_range(base..base + plan.rows()))
            .shifted_back(base);
        let at = if sizes.is_some() {
            own.clone()
        } else {
            boundaries(&own).map_err(|e| vortex_err!("offsets: {e:?}"))?
        };
        let whole = &vec![FieldMask::All].into();
        let flags = valid
            .map(|v| self.chunk(v, base, rows, whole, ctx))
            .transpose()?;
        let starts = self.chunk(offsets, 0, &at, whole, ctx)?;
        let lengths = sizes
            .as_ref()
            .map(|s| self.chunk(s, 0, &own, whole, ctx))
            .transpose()?;
        let (Some(starts), false, false) = (
            starts,
            matches!(flags, Some(None)),
            matches!(lengths, Some(None)),
        ) else {
            return Ok(None);
        };
        let flags = flags
            .flatten()
            .map(|f| {
                VortexResult::Ok(
                    f.execute::<BoolArray>(ctx)?
                        .to_mask_fill_null_false(ctx)?
                        .iter()
                        .collect::<Vec<_>>(),
                )
            })
            .transpose()?;
        let starts = numbers(starts, ctx)?;
        let lengths = lengths.flatten().map(|l| numbers(l, ctx)).transpose()?;
        let mapping = match &lengths {
            Some(sizes) => Mapping::Views {
                offsets: starts.as_slice::<u64>(),
                sizes: sizes.as_slice::<u64>(),
            },
            None => Mapping::Offsets(starts.as_slice::<u64>()),
        };
        let map = mapping
            .resolve_packed(&own, flags.as_deref(), elements.rows())
            .map_err(|e| vortex_err!("invalid selected lists: {e:?}"))?;
        if let Some(test) = wanted.membership {
            return test.evaluate(
                self,
                elements,
                &map,
                below(&wanted.masks, &Field::ElementType),
                ctx,
            );
        }
        let limit = wanted.limit.filter(|_| sizes.is_none());
        let kept = match wanted.keep {
            Some(keep) => {
                let Some((hits, seen)) = self.passing(elements, map.rows(), keep, limit, ctx)?
                else {
                    return Ok(None);
                };
                Some((hits, seen, keep))
            }
            None => None,
        };
        let map = if let (None, Some(n)) = (&kept, limit) {
            let prefix = map.rows().delivery_prefix(n, false);
            map.retain(&prefix)
        } else {
            map
        };
        let map = match &kept {
            Some((hits, ..)) => map.retain(hits),
            None => map,
        };
        let values = match kept {
            None => self.elements(
                elements,
                map.rows(),
                below(&wanted.masks, &Field::ElementType),
                ctx,
            )?,
            Some((_, seen, keep)) if keep.rest.is_empty() => Some(seen),
            Some((_, seen, keep)) => self
                .elements(elements, map.rows(), keep.rest.clone(), ctx)?
                .map(|rest| {
                    let Some(schema) = elements.dtype().as_struct_fields_opt() else {
                        return Ok(rest);
                    };
                    let (seen, rest) = (
                        seen.execute::<StructArray>(ctx)?,
                        rest.execute::<StructArray>(ctx)?,
                    );
                    let fields = schema
                        .names()
                        .iter()
                        .enumerate()
                        .map(|(i, name)| {
                            if below(&keep.rest, &Field::Name(name.clone())).is_empty() {
                                &seen
                            } else {
                                &rest
                            }
                            .unmasked_field(i)
                            .clone()
                        })
                        .collect::<Vec<_>>();
                    VortexResult::Ok(
                        StructArray::try_new(
                            schema.names().clone(),
                            fields,
                            seen.len(),
                            seen.struct_validity(),
                        )?
                        .into_array(),
                    )
                })
                .transpose()?,
        };
        let Some(mut values) = values else {
            return Ok(None);
        };
        let ends = map
            .new_offsets()
            .map_err(|e| vortex_err!("list lengths: {e:?}"))?;
        // Views can stand in any order and overlap.
        if map
            .lists()
            .zip(&ends)
            .any(|(list, &end)| list.elements().start != end && !list.elements().is_empty())
        {
            values = values.take(
                PrimitiveArray::from_iter(map.lists().flat_map(|l| l.elements())).into_array(),
            )?;
        }
        let validity = flags.map_or(Validity::NonNullable, |f| {
            Validity::Array(BoolArray::from_iter(f).into_array())
        });
        Ok(Some(
            ListArray::try_new(
                values,
                PrimitiveArray::from_iter(ends).into_array(),
                validity,
                ctx,
            )?
            .into_array(),
        ))
    }
}

/// Visit only the children still needed by the consumer.
pub(super) fn element_pages<'a>(
    plan: &'a ColumnPlan,
    rows: &'a RowSet,
    split: bool,
) -> impl Iterator<Item = RowSet> + 'a {
    let ends = match plan.shape() {
        Shape::Concat { row_ends, .. } if split => row_ends.as_ref(),
        _ => &[],
    };
    let mut start = 0;
    ends.iter()
        .copied()
        .chain(ends.is_empty().then_some(plan.rows()))
        .filter_map(move |end| {
            let span = start..end;
            start = end;
            rows.overlaps_range(span.clone())
                .then(|| rows.intersect(&RowSet::from_range(span)))
        })
}

pub(super) fn empty(dtype: &DType) -> ArrayRef {
    Canonical::empty(dtype).into_array()
}

impl crate::query::BoundQuery {
    /// What the tests and the output read of a column. The length of a list and whether it is null
    /// come without its elements.
    pub(super) fn wanted(&self, column: usize, cap: u64) -> Wanted<'_> {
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
                return Wanted {
                    masks: unnest.masks.clone(),
                    keep: unnest.keep.as_ref(),
                    limit,
                    membership: None,
                    lengths: false,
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
