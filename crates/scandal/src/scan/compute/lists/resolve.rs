//! A physical selection is a set. The reconstruction recipe retains the
//! original order and multiplicity independently of which bytes were read.

use crate::kernel::row_set::RowSetRepr;
use vortex_array::arrays::{ConstantArray, PrimitiveArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::scalar::NumericOperator;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::plan::{ListMapping, ListSelection, RowSet};

#[derive(Clone, Debug)]
pub(crate) struct ResolvedList {
    pub(crate) elem_rows: RowSet,
    mapping: ListMapping<ArrayRef>,
    validity: Validity,
}

impl ResolvedList {
    pub(super) fn new(
        selected: &ListSelection,
        mapping: ListMapping<ArrayRef>,
        validity: Validity,
        element_count: u64,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Self> {
        let count = usize::try_from(selected.parents.len())
            .map_err(|_| vortex_err!("List parent count exceeds address space"))?;
        let mask = validity.execute_mask(count, ctx)?;
        // Dense, monotone input only needs two scalars. Preserve encoded offsets.
        if let ListMapping::Offsets(offsets) = &mapping
            && matches!(selected.parents.repr(), RowSetRepr::Range(_))
            && mask.all_true()
        {
            vortex_ensure!(
                offsets.dtype().is_int()
                    && !offsets.dtype().is_nullable()
                    && offsets.len().checked_sub(1) == Some(count),
                "List offset count mismatch"
            );
            let mut at = |i| {
                offsets
                    .execute_scalar(i, ctx)?
                    .as_primitive()
                    .as_opt::<u64>()
                    .flatten()
                    .ok_or_else(|| vortex_err!("Expected a non-negative list boundary at {i}"))
            };
            let start = at(0)?;
            let end = at(count)?;
            vortex_ensure!(
                start <= end && end <= element_count,
                "Invalid element bounds {start}..{end} for {element_count} elements"
            );
            let rebased = if start == 0 {
                mapping
            } else {
                let base = ConstantArray::new(start, offsets.len())
                    .into_array()
                    .cast(offsets.dtype().clone())?;
                ListMapping::Offsets(offsets.clone().numeric(base, NumericOperator::Sub)?)
            };
            return Ok(Self {
                elem_rows: RowSet::from_range(start..end),
                mapping: rebased,
                validity,
            });
        }

        let valid = (!mask.all_true()).then(|| mask.to_bit_buffer());
        let mut runs = Vec::new();
        let mut positions = Vec::with_capacity(count.saturating_add(1));
        let mut lengths = Vec::new();
        let views = mapping.sizes().is_some();
        if views {
            lengths.reserve_exact(count);
        }
        let mut compacted = 0_u64;
        let mut previous_end = 0;
        let mut ordered = true;
        selected.for_each_span(
            mapping.offsets(),
            mapping.sizes(),
            valid.as_ref(),
            element_count,
            ctx,
            |_, span| {
                let span = span.unwrap_or(0..0);
                let size = span.end - span.start;
                if views {
                    positions.push(if size == 0 { 0 } else { span.start });
                    lengths.push(size);
                } else {
                    positions.push(compacted);
                    compacted = compacted.saturating_add(size);
                }
                if size > 0 {
                    ordered &= span.start >= previous_end;
                    previous_end = span.end;
                    runs.push(span);
                }
            },
        )?;
        let elem_rows = RowSet::from_ranges(runs);
        let packed = match mapping {
            ListMapping::Offsets(offsets) => {
                vortex_ensure!(ordered, "List boundaries decrease across selected parents");
                positions.push(compacted);
                ListMapping::Offsets(
                    PrimitiveArray::from_iter(positions)
                        .into_array()
                        .cast(offsets.dtype().clone())?,
                )
            }
            ListMapping::Views { offsets, sizes } => {
                let ranks = elem_rows.ranks();
                for start in &mut positions {
                    *start = ranks.before(*start);
                }
                ListMapping::Views {
                    offsets: PrimitiveArray::from_iter(positions)
                        .into_array()
                        .cast(offsets.dtype().clone())?,
                    sizes: PrimitiveArray::from_iter(lengths)
                        .into_array()
                        .cast(sizes.dtype().clone())?,
                }
            }
        };
        Ok(Self {
            elem_rows,
            mapping: packed,
            validity,
        })
    }

    pub(crate) fn assemble(
        self,
        elements: ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        vortex_ensure!(
            elements.len() as u64 == self.elem_rows.len(),
            "List element selection changed cardinality"
        );
        self.mapping.assemble(elements, self.validity, ctx)
    }
}
