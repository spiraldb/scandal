//! Validity that is stored apart. A node over a column says where it is null, with a column of
//! flags that is a plan like any other, so that whoever asks only whether a value is null reads
//! only the flags.
use std::sync::Arc;

use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, Nullability};
use vortex_array::optimizer::ArrayOptimizer;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_ensure};

use super::{ColumnPlan, Shape};

impl ColumnPlan {
    /// A field projected through a nullable parent keeps its physical type.
    /// The parent still supplies its own flags when the struct is assembled.
    pub(crate) fn under(self: Arc<Self>, valid: impl FnOnce() -> Arc<Self>) -> Arc<Self> {
        if self.direct() {
            return self;
        }
        self.with_validity(self.clone(), valid())
    }

    // Both the values and their flags can name entries in another column.
    // Only direct streams need no parent mask before the struct is assembled.
    fn direct(&self) -> bool {
        self.refinement().is_none()
            && match self.shape() {
                Shape::Leaf(_) => true,
                Shape::Validity { child, valid } => child.direct() && valid.direct(),
                _ => false,
            }
    }

    pub(crate) fn with_validity(&self, child: Arc<Self>, valid: Arc<Self>) -> Arc<Self> {
        Arc::new(Self::new(
            child.rows(),
            self.dtype().clone(),
            Shape::Validity { child, valid },
        ))
    }

    pub(crate) fn mask(
        values: ArrayRef,
        flags: ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        // Let encodings apply validity directly. In particular, dictionary
        // codes can carry the mask without expanding the values.
        values.mask(flags)?.optimize_ctx(ctx)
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

#[cfg(test)]
mod tests {
    use super::*;
    use vortex_array::IntoArray;
    use vortex_array::arrays::{BoolArray, ConstantArray, Dict, DictArray, PrimitiveArray};
    use vortex_array::scalar::Scalar;
    use vortex_mask::Mask;

    #[test]
    fn validity_keeps_dictionary_codes_visible() -> VortexResult<()> {
        let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
        let values = DictArray::try_new(
            PrimitiveArray::from_iter([1u32, 0, 1]).into_array(),
            PrimitiveArray::from_iter([10i64, 20]).into_array(),
        )?
        .into_array();
        // Directory columns may become nullable even in files with no nulls.
        let valid = ConstantArray::new(Scalar::from(true), 4)
            .into_array()
            .filter(Mask::from_iter([true, false, true, true]))?;
        let mixed = BoolArray::from_iter([true, false, true]).into_array();
        for (flags, middle) in [(valid, Some(10i64)), (mixed, None)] {
            let result = ColumnPlan::mask(values.clone(), flags, &mut ctx)?;
            assert!(result.is::<Dict>());
            for (row, expected) in [Some(20), middle, Some(20)].into_iter().enumerate() {
                let actual = result.execute_scalar(row, &mut ctx)?;
                assert_eq!(actual.as_primitive().typed_value::<i64>(), expected);
            }
        }
        Ok(())
    }
}
