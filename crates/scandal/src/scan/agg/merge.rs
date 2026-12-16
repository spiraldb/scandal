//! A root-domain proof applies only to disjoint contributions to the same
//! measure from one execution. It cannot authorize appending a second scan.

use std::mem;
use std::sync::{Arc, Weak};

use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::{AccumulatorSet, AccumulatorSlot};
use crate::scan::driver::SharedScan;

pub(super) enum MergeDomain {
    Unrestricted,
    Fresh,
    Independent,
    Worker(Weak<SharedScan>, usize),
}

impl MergeDomain {
    pub(super) fn record_input(&mut self) {
        if !matches!(self, Self::Unrestricted) {
            *self = Self::Independent;
        }
    }

    pub(super) fn reset(&mut self) {
        if !matches!(self, Self::Unrestricted) {
            *self = Self::Fresh;
        }
    }
}

impl AccumulatorSlot {
    fn validate_merge(&self, src: &Self, index: usize) -> VortexResult<()> {
        if !self.same_measure(src) {
            vortex_bail!("incompatible aggregate requests at slot {index}");
        }
        if let (Self::CountStar(a), Self::CountStar(b)) = (self, src) {
            AccumulatorSet::checked_count(*a, *b)?;
        }
        if let (Self::Accumulator { domain: left, .. }, Self::Accumulator { domain: right, .. }) =
            (self, src)
        {
            match (left, right) {
                (MergeDomain::Unrestricted, MergeDomain::Unrestricted)
                | (MergeDomain::Fresh, _)
                | (_, MergeDomain::Fresh) => {}
                (MergeDomain::Worker(a, i), MergeDomain::Worker(b, j)) if i == j && a.ptr_eq(b) => {
                }
                _ => {
                    vortex_bail!("cannot concatenate independent aggregate states at slot {index}")
                }
            }
        }
        Ok(())
    }

    fn transfer(&mut self, src: &mut Self) -> VortexResult<()> {
        if matches!(
            src,
            Self::Accumulator {
                domain: MergeDomain::Fresh,
                ..
            }
        ) {
            return Ok(());
        }
        if matches!(
            self,
            Self::Accumulator {
                domain: MergeDomain::Fresh,
                ..
            }
        ) {
            mem::swap(self, src);
            return Ok(());
        }
        self.merge_slot(src, None)?;
        if let Self::Accumulator { domain, .. } = src {
            domain.reset();
        }
        Ok(())
    }
}

impl AccumulatorSet {
    /// Only a collected worker can supply this provenance. A weak reference
    /// preserves identity without keeping the execution alive.
    pub(in crate::scan) fn collected(mut self, scan: &Arc<SharedScan>) -> Self {
        for (index, slot) in self.slots.iter_mut().enumerate() {
            if let AccumulatorSlot::Accumulator { domain, .. } = slot
                && matches!(domain, MergeDomain::Independent)
            {
                *domain = MergeDomain::Worker(Arc::downgrade(scan), index);
            }
        }
        self
    }

    /// Drain matching measures in caller order. Within a scan, FIRST/LAST
    /// compare physical positions. Measures that need a domain proof may
    /// only transfer into an empty slot or combine workers of the same scan.
    pub fn merge_from(&mut self, other: &mut Self) -> VortexResult<()> {
        if self.slots.len() != other.slots.len() {
            vortex_bail!("cannot merge aggregate sets with different slot counts");
        }
        for (index, (dst, src)) in self.slots.iter().zip(&other.slots).enumerate() {
            dst.validate_merge(src, index)?;
        }
        self.merge_planned(other)
    }

    /// Fold disjoint regions after the planner authorized their reduction.
    pub(in crate::scan) fn merge_planned(&mut self, other: &mut Self) -> VortexResult<()> {
        debug_assert_eq!(self.slots.len(), other.slots.len());
        for (dst, src) in self.slots.iter_mut().zip(&mut other.slots) {
            debug_assert!(dst.same_measure(src));
            dst.transfer(src)?;
        }
        Ok(())
    }

    /// Transfer one matching measure with the same restrictions as [Self::merge_from].
    pub fn merge_slot_from(
        &mut self,
        dst_idx: usize,
        other: &mut Self,
        src_idx: usize,
    ) -> VortexResult<()> {
        let dst = self
            .slots
            .get_mut(dst_idx)
            .ok_or_else(|| vortex_err!("Destination aggregate slot {dst_idx} out of bounds"))?;
        let src = other
            .slots
            .get_mut(src_idx)
            .ok_or_else(|| vortex_err!("Source aggregate slot {src_idx} out of bounds"))?;
        dst.validate_merge(src, dst_idx)?;
        dst.transfer(src)
    }
}
