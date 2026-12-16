//! Cache retention follows the predicates still owed, regardless of which
//! strategies have already been attempted. Ask only about resident slots.

use vortex_array::dtype::{DType, FieldPath};

use super::{selection_contains_path, subset_positional_mask};
use crate::compile::ScanProgram;
use crate::compile::program::ResidualConjuncts;
use crate::morsel::ColumnCache;
use crate::plan::{ColumnSelection, FieldOrdinal, Plan, RowSet, SlotId};
use crate::scan::planner::Selection;

pub(in crate::scan) struct LiveInputs<'a> {
    program: &'a ScanProgram,
    payload: &'a ColumnSelection,
    residuals: ResidualConjuncts<'a>,
    committing: Option<usize>,
    dtype: &'a DType,
    packed: bool,
}

impl<'a> LiveInputs<'a> {
    pub(in crate::scan) fn new(
        program: &'a ScanProgram,
        payload: &'a ColumnSelection,
        residuals: ResidualConjuncts<'a>,
        committing: Option<usize>,
        plan: &'a Plan,
    ) -> Self {
        Self {
            program,
            payload,
            residuals,
            committing,
            dtype: plan.dtype(),
            packed: !matches!(plan, Plan::Struct { .. }),
        }
    }

    fn outstanding(&self, idx: usize) -> bool {
        Some(idx) != self.committing && !self.residuals.covers(idx)
    }

    pub(in crate::scan) fn field(&self, id: FieldOrdinal) -> bool {
        // A terminal caches the complete root in one synthetic slot,
        // even if its logical schema is a struct with many fields.
        if self.packed {
            return !self.payload.is_empty()
                || self
                    .program
                    .conjuncts
                    .iter()
                    .enumerate()
                    .any(|(idx, c)| self.outstanding(idx) && !c.filter_cols.is_empty());
        }
        self.payload.contains_field(id, self.dtype) || self.filter_field(id)
    }

    fn filter_field(&self, id: FieldOrdinal) -> bool {
        if let Some(users) = self.program.field_consumers(id) {
            // Start after the committing consumer in the common compiled
            // order. Earlier users can still owe work after a declined hook
            // or a generation change, so wrap around before releasing.
            let start = self
                .committing
                .map_or(0, |i| users.partition_point(|&u| u <= i));
            return users[start..]
                .iter()
                .chain(&users[..start])
                .any(|&idx| self.outstanding(idx));
        }
        self.program
            .conjuncts
            .iter()
            .enumerate()
            .any(|(idx, c)| self.outstanding(idx) && c.filter_cols.contains_field(id, self.dtype))
    }

    pub(in crate::scan) fn filter_path(&self, top: FieldOrdinal, path: &FieldPath) -> bool {
        if !self.packed && path.parts().len() == 1 && matches!(self.dtype, DType::Struct(..)) {
            return self.filter_field(top);
        }
        self.nested_filter(path)
    }

    fn nested_filter(&self, path: &FieldPath) -> bool {
        self.program.conjuncts.iter().enumerate().any(|(idx, c)| {
            self.outstanding(idx) && selection_contains_path(&c.filter_cols, path, self.dtype)
        })
    }

    /// A dictionary result covers only the outstanding rows. Cached
    /// columns are in live-row coordinates, including any proven islands.
    pub(in crate::scan) fn apply_scoped_matches(
        &self,
        cache: &mut ColumnCache,
        active: &RowSet,
        scope: &RowSet,
        matches: &RowSet,
    ) -> RowSet {
        let kept = Selection::survivors(active, scope, matches);
        if !cache.is_empty() && kept.len() < active.len() {
            let mask = subset_positional_mask(active, &kept);
            cache.narrow_rows_live(active, &kept, &mask, |slot| self.slot(slot));
        }
        kept
    }

    pub(in crate::scan) fn slot(&self, slot: SlotId) -> bool {
        match self.program.field_for_slot(slot) {
            Some(id) => self.field(id),
            None => {
                let path = &self.program.slots[slot.0];
                selection_contains_path(self.payload, path, self.dtype) || self.nested_filter(path)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use vortex_array::dtype::{FieldNames, Nullability, PType, StructFields};
    use vortex_error::VortexResult;

    use super::*;
    use crate::plan::{ConjunctSatisfaction as Proof, RowSet, and, col, lit, not_eq};

    #[test]
    fn resident_slots_match_recount_after_partial_declined_and_reopened_steps() -> VortexResult<()>
    {
        let number = DType::Primitive(PType::I64, Nullability::NonNullable);
        let dtype = DType::Struct(
            StructFields::new(
                FieldNames::from(["x", "unused", "output", "y"]),
                vec![number; 4],
            ),
            Nullability::NonNullable,
        );
        let filter = and(
            and(not_eq(col("y"), lit(5_i64)), not_eq(col("x"), lit(6_i64))),
            not_eq(col("y"), lit(7_i64)),
        )
        .bind(&dtype)?;
        let payload = ColumnSelection::from_indices(vec![FieldOrdinal(2)]);
        let program = ScanProgram::compile(&dtype, Some(filter), payload.clone())?;
        assert_eq!(program.conjuncts.len(), 3);
        // Independent remaining-use counts, updated on transitions in
        // non-compiled order. The first attempted consumer declines.
        let mut remaining = [0_i32; 4];
        let mut proofs = [Proof::None, Proof::None, Proof::None];
        let mut versions = [None; 3];
        for c in program.conjuncts.iter() {
            for id in c.filter_cols.indices().expect("flat") {
                remaining[id.0] += 1;
            }
        }
        for (idx, proof, generation, change) in [
            (0, Proof::None, None, 0),
            (2, Proof::Partial(RowSet::from_range(4..6)), None, 0),
            (1, Proof::AllAtGen(3), Some(3), -1),
            (2, Proof::All, None, -1),
            (1, Proof::AllAtGen(3), Some(4), 1),
            (0, Proof::All, None, -1),
            (1, Proof::AllAtGen(4), Some(4), -1),
        ] {
            if idx == 2 && change == -1 {
                let before = LiveInputs {
                    program: &program,
                    payload: &payload,
                    residuals: program.residuals(&proofs).snapshot(&versions),
                    committing: Some(idx),
                    dtype: &dtype,
                    packed: false,
                };
                assert!(
                    before.field(FieldOrdinal(3)),
                    "declined first use is still owed"
                );
            }
            proofs[idx] = proof;
            versions[idx] = generation;
            for id in program.conjuncts[idx].filter_cols.indices().expect("flat") {
                remaining[id.0] += change;
            }
            let live = LiveInputs {
                program: &program,
                payload: &payload,
                residuals: program.residuals(&proofs).snapshot(&versions),
                committing: None,
                dtype: &dtype,
                packed: false,
            };
            assert!(
                LiveInputs {
                    packed: true,
                    residuals: program.residuals(&proofs).snapshot(&versions),
                    ..live
                }
                .slot(program.slot_for_field_ordinal(FieldOrdinal(0)))
            );
            for (i, count) in remaining.iter().enumerate() {
                let id = FieldOrdinal(i);
                let direct = program
                    .conjuncts
                    .iter()
                    .enumerate()
                    .filter(|(j, c)| {
                        !proofs[*j].covers_at(|| versions[*j])
                            && c.filter_cols.contains_field(id, &dtype)
                    })
                    .count();
                assert_eq!(direct, *count as usize);
                assert_eq!(
                    live.slot(program.slot_for_field_ordinal(id)),
                    i == 2 || direct > 0
                );
            }
        }
        Ok(())
    }

    #[test]
    fn nested_payload_keeps_its_ancestors_and_drops_siblings() -> VortexResult<()> {
        let number = DType::Primitive(PType::I64, Nullability::NonNullable);
        let parent = DType::Struct(
            StructFields::new(FieldNames::from(["x", "y"]), vec![number; 2]),
            Nullability::Nullable,
        );
        let dtype = DType::Struct(
            StructFields::new(FieldNames::from(["a"]), vec![parent]),
            Nullability::NonNullable,
        );
        let a = FieldPath::from_name("a");
        let x = a.clone().push("x");
        let y = a.push("y");
        let payload = ColumnSelection::from_paths([x.clone()]);
        let program = ScanProgram::compile(
            &dtype,
            None,
            ColumnSelection::from_paths([x.clone(), y.clone()]),
        )?;
        let live = LiveInputs {
            program: &program,
            payload: &payload,
            residuals: program.residuals(&[]),
            committing: None,
            dtype: &dtype,
            packed: false,
        };
        assert!(live.slot(program.slot_for_field_ordinal(FieldOrdinal(0))));
        assert!(live.slot(program.slot_for_path(&x).expect("x")));
        assert!(!live.slot(program.slot_for_path(&y).expect("y")));
        Ok(())
    }
}
