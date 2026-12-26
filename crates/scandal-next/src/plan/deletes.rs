//! Deleted rows. A node over a plan of rows says which of its rows are gone, with a column of
//! flags that is a plan like any other: it may have pieces, leaves and statistics of its own.
use std::sync::Arc;

use scandal::kernel::RowSet;
use vortex_array::arrays::BoolArray;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::dtype::{DType, Nullability};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_ensure};
use vortex_mask::Mask;

use super::{Bound, Cell, Codec, ColumnPlan, Opening, Plan, Run, Shape, Span, Step};

/// A set of rows as a column of flags: one leaf, opened once, decoded for any range.
struct Flags;

impl Codec for Flags {
    type Inputs = Cell<RowSet>;
    type Opened = Arc<RowSet>;

    fn dtype(&self) -> DType { DType::Bool(Nullability::NonNullable) }

    fn open(&self, _: u32, set: Bound<'_, Self::Inputs>) -> VortexResult<Opening<Self>> { Ok(Step::Ready(set, 0)) }

    fn decode(&self, run: Run<'_, Self::Opened>, _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let mut flags = vec![];
        for piece in run.iter() {
            let rows = usize::try_from(piece.rows.end - piece.rows.start)?;
            let gone = piece.opened.slice_to_mask(piece.rows.clone()).unwrap_or_else(|| Mask::new_false(rows));
            flags.extend(gone.to_bit_buffer().iter().zip(piece.mask.to_bit_buffer().iter()).filter(|(_, keep)| *keep).map(|(gone, _)| gone));
        }
        Ok(BoolArray::from_iter(flags).into_array())
    }
}

impl ColumnPlan {
    /// A column that is true on the rows of `set`, which are positions in `0..rows`.
    pub fn flags(rows: u64, set: Cell<RowSet>) -> Self { Self::leaf(rows, Arc::new(Flags).leaf(0, set)) }
}

impl Plan {
    /// The rows of `child` but those that `deleted` marks. Rows keep their addresses: the node
    /// excludes and never renumbers, so statistics and zones of the child stay true of its
    /// addresses. `deleted` has one non-null flag for each row of the child. What a format knows
    /// of it, such as the number of deleted rows or the parts with none, is its ordinary
    /// evidence.
    ///
    /// Only a plan of rows can be given: a field, and anything below one, cannot carry deletes.
    ///
    /// ```compile_fail,E0308
    /// use scandal_next::plan::{ColumnPlan, Plan};
    /// use std::sync::Arc;
    /// fn in_a_field(field: Arc<ColumnPlan>, deleted: Arc<ColumnPlan>) { let _ = Plan::deletes(field, deleted); }
    /// ```
    #[track_caller]
    pub fn deletes(child: Arc<Self>, deleted: Arc<ColumnPlan>) -> VortexResult<Self> {
        let rows = child.rows();
        // The engine that applies a set at a time makes it from the whole column.
        let stored = Cell::bind(deleted.materialize()?, Vec::<Span>::new(), move |flags, session| {
            let mut ctx = ColumnPlan::context(session);
            let gone = flags.array.as_ref().clone().execute::<BoolArray>(&mut ctx)?.to_mask_fill_null_false(&mut ctx)?;
            let set = RowSet::from_mask(0, gone)?;
            let weight = usize::try_from(set.len())?.saturating_mul(8);
            Ok(Step::Ready(set, weight))
        });
        Self::over(child, deleted, stored, rows)
    }

    /// [`Self::deletes`] for deleted rows that are stored as one set, such as a bitmap or a
    /// vector of positions in one blob: the flags are one leaf, opened once.
    #[track_caller]
    pub fn deleting(child: Arc<Self>, set: Cell<RowSet>) -> VortexResult<Self> {
        let rows = child.rows();
        Self::over(child, Arc::new(ColumnPlan::flags(rows, set.clone())), set, rows)
    }

    #[track_caller]
    fn over(child: Arc<Self>, deleted: Arc<ColumnPlan>, stored: Cell<RowSet>, rows: u64) -> VortexResult<Self> {
        vortex_ensure!(!matches!(child.shape(), Shape::Unopened(_)), "deletes over a plan whose rows are not known");
        deleted.check(&DType::Bool(Nullability::NonNullable), rows..=rows, "deleted")?;
        Ok(Self::new(rows, child.dtype().clone(), Shape::Deletes { child, deleted, stored }))
    }
}
