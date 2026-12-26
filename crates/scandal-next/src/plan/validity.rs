//! Validity that is stored apart. A node over a column says where it is null, with a column of
//! flags that is a plan like any other, so that whoever asks only whether a value is null reads
//! only the flags.
use std::sync::Arc;

use vortex_array::dtype::{DType, Nullability};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure};

use super::{ColumnPlan, Shape};

/// A column under a validity as one plan that gives nullable values. It exists for the present
/// engine, which reads a column that is no struct from one sequence of leaves, and goes with it:
/// nothing outside this crate can read it, and nothing new in it may.
#[derive(Default)]
pub struct Joined(Option<Arc<ColumnPlan>>);

impl Joined {
    pub(crate) fn plan(&self) -> Option<&Arc<ColumnPlan>> { self.0.as_ref() }
}

impl ColumnPlan {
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
        vortex_ensure!(!child.dtype().is_nullable(), "the values below a validity are nullable themselves: {}", child.dtype());
        valid.check(&DType::Bool(Nullability::NonNullable), rows..=rows, "validity")?;
        Ok(Self::new(rows, child.dtype().as_nullable(), Shape::Validity { child, valid, joined: Joined::default() }))
    }

    /// The same column as one plan that gives nullable values: see [`Joined`].
    #[track_caller]
    pub fn joined(mut self, plan: Arc<Self>) -> VortexResult<Self> {
        plan.check(&self.dtype, self.rows..=self.rows, "joined")?;
        let Shape::Validity { joined, .. } = &mut self.shape else { vortex_bail!("no validity to join at {}", self.origin) };
        *joined = Joined(Some(plan));
        Ok(self)
    }
}
