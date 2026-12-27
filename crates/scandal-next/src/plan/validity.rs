//! Validity that is stored apart. A node over a column says where it is null, with a column of
//! flags that is a plan like any other, so that whoever asks only whether a value is null reads
//! only the flags.
use std::sync::Arc;

use vortex_array::arrays::MaskedArray;
use vortex_array::dtype::{DType, Nullability};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_ensure};

use super::{ColumnPlan, Shape};

impl ColumnPlan {
    pub(crate) fn mask(
        values: ArrayRef,
        flags: ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        Ok(MaskedArray::try_new(values, Validity::Array(flags), ctx)?.into_array())
    }

    /// `child` where `valid` is true, and null elsewhere. `child` has no nulls of its own, and
    /// what it holds where `valid` is false is not read as a value. `valid` has one non-null flag
    /// for each row of the child. What a format knows of it, such as the number of nulls, is its
    /// ordinary evidence.
    ///
    /// A format whose validity is in the same bytes as its values (levels in a page) has no use
    /// for this: its leaf gives nullable values.
    #[track_caller]
    pub fn nullable(child: Arc<Self>, valid: Arc<Self>) -> VortexResult<Self> {
        let rows = child.rows();
        vortex_ensure!(
            !child.dtype().is_nullable(),
            "the values below a validity are nullable themselves: {}",
            child.dtype()
        );
        valid.check(
            &DType::Bool(Nullability::NonNullable),
            rows..=rows,
            "validity",
        )?;
        Ok(Self::new(
            rows,
            child.dtype().as_nullable(),
            Shape::Validity { child, valid },
        ))
    }
}
