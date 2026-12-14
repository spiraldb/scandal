//! The host chooses how a scalar reduction is delivered. A partial row has
//! the same schema as a grouped state with zero keys. Each measure can
//! represent different input rows. An untouched measure exports its identity.

use std::num::NonZeroUsize;
use std::sync::Arc;

use vortex_array::arrays::{ConstantArray, StructArray};
use vortex_array::dtype::{DType, FieldNames, Nullability, StructFields};
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use super::{AccumulatorSet, AccumulatorSlot};
use crate::format::ExpansionRequest;
use crate::scan::compute::expr_contains_row_idx;
use crate::scan::group_by::group_by_field_names;

#[derive(Debug)]
pub(in crate::scan) struct PartialWindow {
    pub(in crate::scan) dtype: DType,
    names: FieldNames,
    pub(in crate::scan) max_input_rows: usize,
    fixed: Box<[bool]>,
}

impl PartialWindow {
    fn fixed_state(dtype: &DType) -> bool {
        match dtype {
            DType::Primitive(..)
            | DType::Bool(_)
            | DType::Decimal(..)
            | DType::FixedSizeBinary(..) => true,
            DType::Struct(fields, _) => fields.fields().all(|field| Self::fixed_state(&field)),
            DType::FixedSizeList(element, ..) => Self::fixed_state(element),
            _ => false,
        }
    }

    pub(in crate::scan) fn bind(
        request: &ExpansionRequest,
        limit: NonZeroUsize,
    ) -> VortexResult<Arc<Self>> {
        let program = request.program();
        vortex_ensure!(
            program.is_scalar_aggregate() && !program.aggregates().is_empty(),
            "Partial delivery requires a scalar aggregate"
        );
        vortex_ensure!(
            request.can_reorder_all(),
            "Partial delivery requires order-independent merge semantics"
        );
        // Slicing an input must not change what an expression observes.
        // A dynamic filter has already selected the rows and is independent
        // of a dynamic expression *inside* a measure.
        vortex_ensure!(
            program
                .aggregates()
                .iter()
                .enumerate()
                .all(|(slot, request)| {
                    program.has_stable_aggregate_input(slot)
                        && !request.input.as_ref().is_some_and(expr_contains_row_idx)
                }),
            "Partial delivery requires stable, position-independent aggregate inputs"
        );
        let types =
            AccumulatorSet::expected_partial_dtypes(program.aggregates()).ok_or_else(|| {
                vortex_err!("Partial delivery requires a mergeable state for every measure")
            })?;
        let fixed = types.iter().map(Self::fixed_state).collect();
        let names = group_by_field_names(0, types.len());
        let dtype = DType::Struct(
            StructFields::new(names.clone(), types),
            Nullability::NonNullable,
        );
        Ok(Arc::new(Self {
            dtype,
            names,
            max_input_rows: limit.get(),
            fixed,
        }))
    }

    /// Metadata states cannot be sliced. Bypass only the variable-size
    /// measure when the number of inputs to a whole answer is unknown or
    /// larger than the window. Other measures can still use that source.
    pub(in crate::scan) fn permits(&self, slot: usize, rows: Option<u64>) -> bool {
        self.fixed[slot] || rows.is_some_and(|n| n <= self.max_input_rows as u64)
    }

    pub(in crate::scan) fn permits_tuple(&self, rows: Option<u64>) -> bool {
        rows.is_some_and(|n| n <= self.max_input_rows as u64) || self.fixed.iter().all(|&v| v)
    }

    pub(in crate::scan) fn flush(&self, state: &mut AccumulatorSet) -> VortexResult<ArrayRef> {
        let mut columns = Vec::with_capacity(state.slots.len());
        for slot in &mut state.slots {
            let value = match slot {
                AccumulatorSlot::CountStar(n) => Scalar::from(std::mem::take(n)),
                AccumulatorSlot::Accumulator { acc, .. } => acc.flush()?,
                AccumulatorSlot::Invalid(msg) => return Err(vortex_err!("{msg}")),
            };
            columns.push(ConstantArray::new(value, 1).into_array());
        }
        let row = StructArray::try_new(self.names.clone(), columns, 1, Validity::NonNullable)?
            .into_array();
        vortex_ensure!(
            row.dtype() == &self.dtype,
            "Unexpected partial state schema"
        );
        Ok(row)
    }
}
