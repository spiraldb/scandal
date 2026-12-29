//! Deleted rows. A node over a plan of rows says which of its rows are gone, with a column of
//! flags that is a plan like any other: it may have pieces, leaves and statistics of its own.
use std::any::Any;
use std::sync::Arc;

use crate::condition::{InclusiveUpper, Zone, ZoneTable};
use crate::kernel::RowSet;
use vortex_array::VortexSessionExecute;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, ChunkedArray};
use vortex_array::dtype::{DType, Nullability};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_ensure};
use vortex_mask::Mask;
use vortex_session::VortexSession;

use super::{
    Bound, Cell, Codec, ColumnPlan, Cuts, Evidence, Need, Opening, Plan, Run, Shape, Step,
};

/// A set of rows as a column of flags: one leaf, opened once, decoded for any range.
type Select = dyn Fn(&RowSet) -> Cell<RowSet> + Send + Sync;

struct Flags {
    select: Option<Arc<Select>>,
    rows: u64,
}

impl Codec for Flags {
    type Inputs = Cell<RowSet>;
    type Opened = Arc<RowSet>;

    fn dtype(&self) -> DType {
        DType::Bool(Nullability::NonNullable)
    }

    fn cuts(&self, _: u32, _: Option<&Self::Opened>) -> Cuts {
        Cuts::Anywhere
    }

    fn open(&self, _: u32, set: Bound<'_, Self::Inputs>) -> VortexResult<Opening<Self>> {
        // Slicing a set into flags would silently discard out-of-range positions.
        vortex_ensure!(
            set.bounds().is_none_or(|b| b.end <= self.rows),
            "delete outside group"
        );
        Ok(Step::Ready(set, 0))
    }

    fn decode(&self, run: Run<'_, Self::Opened>, _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let mut flags = run
            .iter()
            .map(|piece| {
                let rows = usize::try_from(piece.rows.end - piece.rows.start)?;
                let gone = piece
                    .opened
                    .slice_to_mask(piece.rows.clone())
                    .unwrap_or_else(|| Mask::new_false(rows));
                let gone = BoolArray::from(gone.to_bit_buffer()).into_array();
                if piece.mask.all_true() {
                    Ok(gone)
                } else {
                    gone.filter(piece.mask)
                }
            })
            .collect::<VortexResult<Vec<_>>>()?;
        if flags.len() == 1 {
            return Ok(flags.remove(0));
        }
        Ok(ChunkedArray::try_new(flags, self.dtype())?.into_array())
    }
}

impl ColumnPlan {
    /// Check the decoded offsets against a manifest and expose its exact count, if present.
    pub fn checked_flags(
        rows: u64,
        set: Cell<RowSet>,
        count: Option<u64>,
        session: &VortexSession,
    ) -> VortexResult<Self> {
        let check = move |set: &RowSet| -> VortexResult<()> {
            vortex_ensure!(
                set.bounds().is_none_or(|r| r.end <= rows) && count.is_none_or(|n| n == set.len()),
                "invalid deletion positions or cardinality"
            );
            Ok(())
        };
        // Keep resident masks available to pruning without a decode step.
        let checked = if let Some(mask) = set.resident() {
            check(mask)?;
            set
        } else {
            Cell::read(set, move |mask| {
                check(&mask)?;
                Ok(Step::Ready(mask.as_ref().clone(), 0))
            })
        };
        let flags = Self::flags(rows, checked);
        let Some(deleted) = count else {
            return Ok(flags);
        };
        vortex_ensure!(deleted <= rows, "invalid deletion count");
        if rows == 0 {
            return Ok(flags);
        }
        let zone = Zone {
            min: Some((deleted == rows).into()),
            upper: Some(InclusiveUpper((deleted > 0).into())),
            min_exact: true,
            max_exact: true,
            null_count: Some(0),
            sum: Some(deleted.into()),
            ..Zone::default()
        };
        let table = ZoneTable::from_zones(
            DType::Bool(Nullability::NonNullable),
            [rows].into(),
            &[zone],
            &mut session.create_execution_ctx(),
        )?;
        Ok(flags.with_evidence(Evidence::zones(Cell::ready(table))))
    }

    /// Like flags, but the recipe may omit deletes outside the requested addresses.
    pub fn selected_flags(
        rows: u64,
        select: impl Fn(&RowSet) -> Cell<RowSet> + Send + Sync + 'static,
    ) -> Self {
        let all = select(&RowSet::from_range(0..rows));
        Self::leaf(
            rows,
            Arc::new(Flags {
                rows,
                select: Some(Arc::new(select)),
            })
            .leaf(0, all),
        )
    }

    pub(crate) fn for_selection(&self, rows: &RowSet) -> Option<Self> {
        let Shape::Leaf(leaf) = self.shape() else {
            return None;
        };
        let flags = (leaf.codec.as_ref() as &dyn Any).downcast_ref::<Flags>()?;
        Some(Self::flags(self.rows(), flags.select.as_ref()?(rows)))
    }

    /// A column that is true on the rows of `set`, which are positions in `0..rows`.
    pub fn flags(rows: u64, set: Cell<RowSet>) -> Self {
        Self::leaf(rows, Arc::new(Flags { rows, select: None }).leaf(0, set))
    }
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
        vortex_ensure!(
            !matches!(child.shape(), Shape::Unopened(_)),
            "deletes over a plan whose rows are not known"
        );
        Self::deletes_over_exact(child, deleted)
    }

    /// The same over an unopened file whose exact row count is known in advance.
    #[track_caller]
    pub fn deletes_over_exact(child: Arc<Self>, deleted: Arc<ColumnPlan>) -> VortexResult<Self> {
        let rows = child.rows();
        deleted.check(
            &DType::Bool(Nullability::NonNullable),
            rows..=rows,
            "deleted",
        )?;
        Ok(Self::new(
            rows,
            child.dtype().clone(),
            Shape::Deletes { child, deleted },
        ))
    }

    /// A stored position set supplies one leaf of the flag plan.
    pub fn deleting(child: Arc<Self>, set: Cell<RowSet>) -> VortexResult<Self> {
        let flags = ColumnPlan::flags(child.rows(), set);
        Self::deletes(child, Arc::new(flags))
    }
}

impl ColumnPlan {
    /// The rows that any of these columns flags, each from its own row on.
    pub(crate) fn any_flag(rows: u64, parts: Vec<(u64, Arc<Self>)>) -> VortexResult<Arc<Self>> {
        if let [(0, flags)] = &parts[..]
            && flags.rows() == rows
        {
            return Ok(flags.clone());
        }
        let sets = parts
            .iter()
            .map(|(_, flags)| flags.delete_set())
            .collect::<VortexResult<Vec<_>>>()?;
        let union = Cell::read(sets, move |sets| {
            let masks = sets
                .zip(&parts)
                .map(|(s, (start, _))| s.shifted_forward(*start))
                .collect::<VortexResult<Vec<_>>>()?;
            Ok(Step::Ready(RowSet::union_all(masks), 0))
        });
        Ok(Arc::new(Self::flags(rows, union)))
    }

    // Gather and the scan share this conversion. The delete consumer
    // takes a whole set. Program places the flag plan directly.
    pub(crate) fn delete_set(&self) -> VortexResult<Cell<RowSet>> {
        // The set backing Flags is already the answer. A fresh cell
        // would turn resident deletes into a wait and lose pruning.
        if let Shape::Leaf(leaf) = self.shape()
            && (leaf.codec.as_ref() as &dyn Any).is::<Flags>()
            && let [Need::Value(set)] = leaf.inputs()
        {
            let value: super::Value = set.clone();
            return Ok(Cell(value.downcast().expect("flags take a row set")));
        }
        Ok(Cell::bind(self.materialize()?, |flags, session| {
            let mut ctx = Self::context(session);
            let gone = flags
                .array
                .as_ref()
                .clone()
                .execute::<BoolArray>(&mut ctx)?
                .to_mask_fill_null_false(&mut ctx)?;
            let set = RowSet::from_mask(0, gone)?;
            let weight = usize::try_from(set.len())?.saturating_mul(8);
            Ok(Step::Ready(set, weight))
        }))
    }
}
