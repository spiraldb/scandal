//! Lists in a page. Pages count rows. The offsets are a column like any other, and the elements are
//! rows of their own, known once the offsets of the selected rows are.
use super::*;
use crate::condition::Conditions;
use crate::execution::evaluation::Membership;
use scandal_list::{Mapping, boundaries};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{ConstantArray, ListArray, PrimitiveArray, StructArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, Field, FieldMask, Nullability::NonNullable, PType};
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{Canonical, ExecutionCtx, IntoArray};
use vortex_error::vortex_err;

use crate::plan::FieldMaskExt;

/// What a take reads below a column, and the elements that it keeps of its lists.
#[derive(Clone, Default)]
pub(crate) struct Wanted<'a> {
    pub masks: Vec<FieldMask>,
    pub visible: Option<&'a RowSet>,
    pub keep: Option<&'a Keep>,
    pub(crate) limit: Option<u64>,
    pub validity_only: bool,
    pub unary_filter: bool,
    pub prefer_encoded_codes: bool,
    pub histogram: Option<&'a crate::kernel::histogram::HistogramSlot>,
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
    test: Arc<Conditions>,
    reads: Vec<FieldMask>,
    rest: Vec<FieldMask>,
}

impl Keep {
    pub fn new(
        test: Arc<Conditions>,
        reads: Vec<FieldMask>,
        all: &[FieldMask],
        element: &DType,
    ) -> Self {
        let covers = |seen: &[FieldMask], needed: &[FieldMask]| {
            seen.contains(&FieldMask::All) || needed.iter().all(|m| seen.contains(m))
        };
        let rest = match element.as_struct_fields_opt() {
            _ if reads.is_empty() => all.to_vec(),
            _ if covers(&reads, all) => vec![],
            None => all.to_vec(),
            // A field is read in one go, so one that lacks a part comes whole.
            Some(fields) => fields
                .names()
                .iter()
                .flat_map(|name| {
                    let field = Field::Name(name.clone());
                    let (seen, needed) = (reads.step(&field), all.step(&field));
                    let covered = covers(&seen, &needed);
                    needed
                        .into_iter()
                        .filter(move |_| !covered)
                        .map(move |mask| {
                            let mut path = vec![field.clone()];
                            if let FieldMask::Exact(rest) | FieldMask::Prefix(rest) = mask {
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
pub(crate) fn unread(dtype: &DType, rows: u64) -> ArrayRef {
    ConstantArray::new(Scalar::default_value(dtype), rows as usize).into_array()
}

fn numbers(array: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<PrimitiveArray> {
    array
        .cast(DType::Primitive(PType::U64, NonNullable))?
        .execute(ctx)
}

impl<W> Arrived<'_, W> {
    pub(crate) fn fields(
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
            let masks = wanted.masks.step(&Field::Name(name.clone()));
            fields.push(if masks.is_empty() {
                Some(unread(&schema.field_by_index(i).unwrap(), count))
            } else {
                self.chunk(
                    &plan.field(i)?,
                    base,
                    rows,
                    &Wanted {
                        masks,
                        visible: wanted.visible,
                        ..Default::default()
                    },
                    ctx,
                )?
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

    pub(crate) fn elements(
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
        map: &scandal_list::Resolved<'_, u64>,
        keep: &Keep,
        limit: Option<u64>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<(RowSet, ArrayRef)>> {
        let mut kept = vec![];
        let mut arrays = vec![];
        let mut remaining = limit.unwrap_or(u64::MAX);
        let Some((_, candidates)) = self.element_proofs(plan, map, &keep.test, None, ctx)? else {
            return Ok(None);
        };
        for page in element_pages(plan, &candidates, limit.is_some()) {
            if remaining == 0 {
                break;
            }
            let Some(seen) = self.elements(plan, &page, keep.reads.clone(), ctx)? else {
                return Ok(None);
            };
            let (passing, seen) = keep.test.select_elements(page, seen, ctx)?;
            let passing = passing.delivery_prefix(remaining, false);
            if passing.is_empty() {
                continue;
            }
            remaining -= passing.len();
            arrays.push(seen.slice(0..passing.len() as usize)?);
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

    /// Only visible rows reach the offsets.
    pub(crate) fn lists(
        &self,
        plan: &ColumnPlan,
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
        let selected = rows.intersect(&RowSet::from_range(base..base + plan.rows()));
        let visible = wanted.visible.map(|active| selected.intersect(active));
        let own = visible
            .as_ref()
            .filter(|v| !v.is_empty())
            .unwrap_or(&selected)
            .shifted_back(base);
        let at = if sizes.is_some() {
            own.clone()
        } else {
            boundaries(&own).map_err(|e| vortex_err!("offsets: {e:?}"))?
        };
        let whole = &Wanted {
            visible: visible.as_ref().filter(|set| set.is_empty()),
            ..vec![FieldMask::All].into()
        };
        let starts = self.chunk(offsets, 0, &at, whole, ctx)?;
        let lengths = sizes
            .as_ref()
            .map(|s| self.chunk(s, 0, &own, whole, ctx))
            .transpose()?;
        let (Some(starts), false) = (starts, matches!(lengths, Some(None))) else {
            return Ok(None);
        };
        if visible.as_ref().is_some_and(RowSet::is_empty) {
            return Ok(Some(unread(plan.dtype(), selected.len())));
        }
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
            .resolve_packed(&own, None, elements.rows())
            .map_err(|e| vortex_err!("invalid selected lists: {e:?}"))?;
        if let Some(test) = wanted.membership {
            return test.evaluate(
                self,
                elements,
                &map,
                wanted.masks.step(&Field::ElementType),
                ctx,
            );
        }
        let limit = wanted.limit.filter(|_| sizes.is_none());
        let kept = match wanted.keep {
            Some(keep) => {
                let Some((hits, seen)) = self.passing(elements, &map, keep, limit, ctx)? else {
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
                wanted.masks.step(&Field::ElementType),
                ctx,
            )?,
            Some((_, seen, keep)) if keep.rest.is_empty() => Some(seen),
            // A fieldless predicate has only a placeholder. Lists, like
            // scalar elements, are projected as a unit after filtering.
            Some((_, _, keep)) if keep.reads.is_empty() || !elements.dtype().is_struct() => {
                self.elements(elements, map.rows(), keep.rest.clone(), ctx)?
            }
            Some((_, seen, keep)) => self
                .elements(elements, map.rows(), keep.rest.clone(), ctx)?
                .map(|rest| {
                    let schema = elements.dtype().as_struct_fields();
                    let (seen, rest) = (
                        seen.execute::<StructArray>(ctx)?,
                        rest.execute::<StructArray>(ctx)?,
                    );
                    let fields = schema
                        .names()
                        .iter()
                        .enumerate()
                        .map(|(i, name)| {
                            if keep.rest.step(&Field::Name(name.clone())).is_empty() {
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
        // Offset spans are already validated in order. Only views can overlap or run backwards.
        if sizes.is_some()
            && map
                .lists()
                .zip(&ends)
                .any(|(list, &end)| list.elements().start != end && !list.elements().is_empty())
        {
            values = values.take(
                PrimitiveArray::from_iter(map.lists().flat_map(|l| l.elements())).into_array(),
            )?;
        }
        // Repeat the preceding boundary, never the first list's elements.
        let mut offsets = ctx.allocator().with_capacity(selected.len() as usize + 1);
        if let Some(live) = visible
            && live.len() < selected.len()
        {
            let mask = selected.subset_positional_mask(&live);
            let mut i = 0;
            let boundaries = mask.iter().map(|ok| {
                i += usize::from(ok);
                ends[i]
            });
            offsets.extend(std::iter::once(0).chain(boundaries));
        } else {
            offsets.extend_from_slice(&ends);
        }
        let ends = PrimitiveArray::new(offsets.freeze(), Validity::NonNullable);
        Ok(Some(
            ListArray::try_new(values, ends.into_array(), Validity::NonNullable, ctx)?.into_array(),
        ))
    }
}

/// Visit only the children still needed by the consumer.
pub(crate) fn element_pages<'a>(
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

pub(crate) fn empty(dtype: &DType) -> ArrayRef {
    Canonical::empty(dtype).into_array()
}
