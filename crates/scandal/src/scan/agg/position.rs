//! FIRST and LAST select a non-null value in source order. Within a disjoint
//! region Vortex owns that ordering. Between regions only the winning region
//! needs to survive, independently for each measure.

use std::mem;

use vortex_array::aggregate_fn::fns::first::First;
use vortex_array::aggregate_fn::fns::last::Last;
use vortex_error::{VortexResult, vortex_bail};

use super::{ScanAggSlot, ScanAggState};
use crate::plan::{AggRequest, AggregateFnRef};
use crate::scan::frontier::SourcePosition;

/// A tag belongs to the winning non-null value, never to the accumulator as a
/// whole. A null contribution cannot move it. An unpositioned winner has no tag.
#[derive(Debug, Default)]
pub struct Winner(Option<Box<SourcePosition>>);

impl Winner {
    /// A direct append can only displace a tagged LAST. FIRST already has a value.
    pub(super) fn can_be_replaced(&self, func: &AggregateFnRef) -> bool {
        self.0.is_some() && func.is::<Last>()
    }
}

/// Keep only the selectors for one region. Other measures fold directly into
/// their original accumulators, preserving overflow behavior.
pub(in crate::scan) struct SelectorScratch(Vec<(usize, ScanAggSlot)>);

impl SelectorScratch {
    pub(in crate::scan) fn new(requests: &[AggRequest]) -> Self {
        Self(
            requests
                .iter()
                .enumerate()
                .filter(|(_, req)| req.func.is::<First>() || req.func.is::<Last>())
                .map(|(idx, req)| (idx, ScanAggSlot::new(req)))
                .collect(),
        )
    }
}

impl ScanAggState {
    pub(in crate::scan) fn swap_selectors(&mut self, scratch: &mut SelectorScratch) {
        for (idx, tmp) in &mut scratch.0 {
            mem::swap(&mut self.slots[*idx], tmp);
        }
    }

    /// Restore the running selectors and drain the region into them.
    pub(in crate::scan) fn merge_selectors_at(
        &mut self,
        scratch: &mut SelectorScratch,
        position: &SourcePosition,
    ) -> VortexResult<()> {
        for (idx, tmp) in &mut scratch.0 {
            let slot = &mut self.slots[*idx];
            mem::swap(slot, tmp);
            slot.merge_slot(tmp, Some(position))?;
        }
        Ok(())
    }
}

impl ScanAggSlot {
    pub(super) fn merge_slot(
        &mut self,
        src: &mut Self,
        region: Option<&SourcePosition>,
    ) -> VortexResult<()> {
        match (self, src) {
            (Self::CountStar(a), Self::CountStar(b)) => {
                *a = a.saturating_add(mem::take(b));
            }
            (
                Self::Accumulator {
                    acc: a,
                    winner: Winner(current),
                    func,
                    ..
                },
                Self::Accumulator {
                    acc: b,
                    winner: Winner(incoming),
                    ..
                },
            ) => {
                if region.is_none() && current.is_none() && incoming.is_none() {
                    return a.merge_from(b.as_mut());
                }

                if incoming.is_none() && b.partial_scalar()?.is_null() {
                    return a.merge_from(b.as_mut());
                }

                // Compare only inside a scan. Across scans (and for ordinary
                // host partials), Vortex concatenates in caller order.
                let candidate = incoming.as_deref().or(region);
                let reverse = current
                    .as_deref()
                    .zip(candidate)
                    .is_some_and(|(old, new)| old.same_scan(new) && new < old);
                let replace = if func.is::<First>() {
                    reverse || (current.is_none() && a.partial_scalar()?.is_null())
                } else {
                    !reverse
                };

                // Vortex validates function and dtype and drains the loser.
                if reverse {
                    b.merge_from(a.as_mut())?;
                    mem::swap(a, b);
                } else {
                    a.merge_from(b.as_mut())?;
                }
                if replace {
                    if let (Some(old), Some(new)) = (current.as_deref_mut(), candidate) {
                        old.clone_from(new);
                    } else {
                        *current = incoming.take().or_else(|| region.cloned().map(Box::new));
                    }
                }
                *incoming = None;
            }
            (Self::Invalid(msg), _) | (_, Self::Invalid(msg)) => vortex_bail!("{msg}"),
            _ => vortex_bail!("Mismatched ScanAggSlot variants in merge_from"),
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use vortex_array::IntoArray;
    use vortex_array::aggregate_fn::{AggregateFnVTableExt, EmptyOptions};
    use vortex_array::arrays::ConstantArray;
    use vortex_array::dtype::{DType, Nullability, PType};
    use vortex_array::scalar::Scalar;

    use super::*;
    use crate::compile::EvidenceEvaluator;

    #[test]
    fn selector_positions_survive_host_merges_and_reset_on_finish() -> VortexResult<()> {
        let dtype = DType::Primitive(PType::I64, Nullability::Nullable);
        let requests = [
            AggRequest::root(dtype.clone(), First.bind(EmptyOptions)),
            AggRequest::root(dtype.clone(), Last.bind(EmptyOptions)),
            AggRequest::row_count(),
        ];
        let mut host = ScanAggState::try_new(&requests)?;
        let mut worker = ScanAggState::try_new(&requests)?;
        let mut scratch = SelectorScratch::new(&requests);
        let scan = SourcePosition::root();
        let value = |v| Scalar::primitive(v, Nullability::Nullable);
        let null = Scalar::null(dtype);
        for (row, first, last) in [
            (50, value(1_i64), null.clone()),
            (10, null, value(9)),
            (30, value(7), value(3)),
            (20, value(8), value(4)),
            (40, value(2), value(5)),
        ] {
            worker.swap_selectors(&mut scratch);
            worker.fold_partial(0, &first)?;
            worker.fold_partial(1, &last)?;
            worker.fold_row_count(1)?;
            worker.merge_selectors_at(&mut scratch, &scan.at_row(row))?;
            if row == 30 {
                host.merge_from(&mut worker)?;
            }
        }
        for slot in 0..requests.len() {
            host.merge_slot_from(slot, &mut worker, slot)?;
        }
        assert_eq!(host.finish()?, [value(8), value(5), Scalar::from(5_u64)]);

        for (row, first, last) in [(30, 6, 6), (25, 1, 3), (35, 4, 2)] {
            host.swap_selectors(&mut scratch);
            host.fold_partial(0, &value(first))?;
            host.fold_partial(1, &value(last))?;
            host.merge_selectors_at(&mut scratch, &scan.at_row(row))?;
        }
        assert_eq!(host.finish()?, [value(1), value(2), Scalar::from(0_u64)]);
        Ok(())
    }

    #[test]
    fn host_appends_independent_scans_and_untagged_values_in_order() -> VortexResult<()> {
        let dtype = DType::Primitive(PType::I64, Nullability::Nullable);
        let requests = [
            AggRequest::root(dtype.clone(), First.bind(EmptyOptions)),
            AggRequest::root(dtype.clone(), Last.bind(EmptyOptions)),
        ];
        let mut scratch = SelectorScratch::new(&requests);
        let value = |v: i64| Scalar::primitive(v, Nullability::Nullable);
        let mut region = |scan: &SourcePosition, row, v| -> VortexResult<ScanAggState> {
            let mut state = ScanAggState::try_new(&requests)?;
            state.swap_selectors(&mut scratch);
            state.fold_partial(0, &value(v))?;
            state.fold_partial(1, &value(v))?;
            state.merge_selectors_at(&mut scratch, &scan.at_row(row))?;
            Ok(state)
        };
        let a = SourcePosition::root();
        let b = SourcePosition::root();
        let mut host = region(&a, 100, 1)?;
        host.merge_from(&mut region(&b, 5, 2)?)?;
        host.merge_from(&mut region(&b, 2, 3)?)?;
        assert_eq!(host.finish()?, [value(1), value(2)]);

        // A scalar prefix survives the first positioned contribution.
        host.fold_partial(0, &value(4))?;
        host.fold_partial(1, &value(4))?;
        host.merge_from(&mut region(&a, 90, 5)?)?;
        host.fold_partial(1, &Scalar::null(dtype))?;
        host.merge_from(&mut region(&a, 70, 6)?)?;
        assert_eq!(host.finish()?, [value(4), value(5)]);

        // A non-null suffix displaces LAST and relinquishes its position.
        // Check all three routes for appending an unpositioned contribution.
        for route in 0..3 {
            host.merge_from(&mut region(&a, 90, 7)?)?;
            match route {
                0 => host.fold_partial(1, &value(8))?,
                1 => {
                    let mut suffix = ScanAggState::try_new(&requests)?;
                    suffix.fold_partial(1, &value(8))?;
                    host.merge_from(&mut suffix)?;
                }
                _ => {
                    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
                    let batch = ConstantArray::new(value(8), 1).into_array();
                    host.fold_batch(&batch, &requests, &mut ctx)?;
                }
            }
            assert_eq!(host.export_partials()?, [Some(value(7)), Some(value(8))]);
            assert!(matches!(
                &host.slots[1],
                ScanAggSlot::Accumulator {
                    winner: Winner(None),
                    ..
                }
            ));
            host.merge_from(&mut region(&b, 10, 9)?)?;
            assert_eq!(host.finish()?, [value(7), value(9)]);
        }
        Ok(())
    }
}
