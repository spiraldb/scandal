//! Choose the next page proofs and their coordinate dependencies.
use crate::compile::CompiledConjunct;
use crate::format::{ExpansionRequest, FetchDecode};
use crate::io::{IoScheduler, ReadTarget};
use crate::kernel::morsel::{PageCost, PageMorsels};
use crate::plan::{ColumnSelection, EvidenceCost, FieldOrdinal};
use vortex_error::VortexResult;

/// One iterative refinement batch selected for a single group.
#[derive(Default)]
pub struct RefinementBatch {
    proofs: Vec<usize>,
    fields: Vec<usize>,
    pub later: Vec<usize>,
    more_proofs: bool,
    need_offsets: bool,
    pub projected: Vec<usize>,
}

/// Sorted physical leaves for the remaining predicates and projection.
pub struct PageDemand {
    /// Leaves referenced by predicates executable in this generation.
    active: Vec<usize>,
    /// Leaves used for proofs, including any already decoded.
    pub filters: Vec<usize>,
    /// All leaves participating in window sizing, including filter leaves.
    pub offsets: Vec<usize>,
    // A predicate may reference no physical leaves. Its presence still
    // distinguishes this request from an unfiltered projection.
    indexed: bool,
}

impl PageDemand {
    /// A predicate needs locations alongside statistics. Only an optional
    /// projection can omit locations when whole groups already suffice.
    #[must_use]
    pub fn from_columns(
        projection: Option<&ColumnSelection>,
        conjuncts: &[CompiledConjunct],
        extra: &[FieldOrdinal],
        mut leaves: impl FnMut(&ColumnSelection) -> Vec<usize>,
    ) -> Self {
        let mut filters = Vec::new();
        for conjunct in conjuncts {
            filters.extend(leaves(&conjunct.filter_cols));
        }
        filters.sort_unstable();
        filters.dedup();
        let active = filters.clone();
        if !extra.is_empty() {
            filters.extend(leaves(&ColumnSelection::from_indices(extra.to_vec())));
        }
        filters.sort_unstable();
        filters.dedup();

        let mut offsets = projection.map(leaves).unwrap_or_default();
        offsets.extend_from_slice(&filters);
        offsets.sort_unstable();
        offsets.dedup();
        Self {
            active,
            filters,
            offsets,
            indexed: !conjuncts.is_empty() || !extra.is_empty(),
        }
    }

    /// Price the group's own chunks during refinement and the whole
    /// directory at open. Both use the surviving group count for parallelism.
    pub fn needed(
        &self,
        groups: usize,
        morsels: PageMorsels,
        costs: impl Iterator<Item = PageCost>,
    ) -> bool {
        groups != 0
            && !self.offsets.is_empty()
            && (self.indexed || morsels.needs_offsets(groups, costs))
    }
}

impl PageDemand {
    /// Choose resident proofs before cold ones. A proof may eliminate
    /// the entire group, so defer unrelated offsets until it survives.
    pub fn select(
        self,
        groups: usize,
        morsels: PageMorsels,
        group_cost: impl FnOnce(&[usize]) -> PageCost,
        completed: &[usize],
        mut proof: impl FnMut(usize) -> Option<EvidenceCost>,
        mut offset: impl FnMut(usize) -> Option<EvidenceCost>,
    ) -> RefinementBatch {
        let need_offsets =
            morsels.needs_offsets(groups, std::iter::once_with(|| group_cost(&self.offsets)));
        if groups == 0 || self.offsets.is_empty() || !(self.indexed || need_offsets) {
            return RefinementBatch {
                projected: self.offsets,
                ..Default::default()
            };
        }
        let projected = self.offsets;
        let mut active_proofs = Vec::new();
        let mut downstream_proofs = Vec::new();
        for leaf in self.filters {
            if completed.binary_search(&leaf).is_err()
                && let Some(cost) = proof(leaf)
            {
                if self.active.binary_search(&leaf).is_ok() {
                    active_proofs.push((leaf, cost));
                } else {
                    downstream_proofs.push((leaf, cost));
                }
            }
        }
        let field_offsets: Vec<_> = projected
            .iter()
            .filter_map(|&leaf| Some((leaf, offset(leaf)?)))
            .collect();
        let mut proofs = Vec::new();
        let mut fields = Vec::new();
        let mut later = Vec::new();
        let mut more_proofs = false;

        let next = active_proofs
            .iter()
            .min_by_key(|(_, cost)| *cost)
            .map(|(leaf, _)| *leaf);
        for (leaf, cost) in active_proofs {
            if matches!(cost, EvidenceCost::InMemory) || next == Some(leaf) {
                proofs.push(leaf);
            } else {
                more_proofs = true;
            }
        }
        for (leaf, cost) in downstream_proofs {
            if next.is_some() && cost != EvidenceCost::InMemory {
                more_proofs = true;
            } else {
                proofs.push(leaf);
            }
        }
        proofs.sort_unstable();

        let defer = next.is_some()
            && (more_proofs
                || field_offsets.iter().any(|(leaf, cost)| {
                    proofs.binary_search(leaf).is_err() && !matches!(cost, EvidenceCost::InMemory)
                }));
        for (leaf, _) in field_offsets {
            if !defer || proofs.binary_search(&leaf).is_ok() {
                fields.push(leaf);
            } else {
                later.push(leaf);
            }
        }

        RefinementBatch {
            proofs,
            fields,
            later,
            more_proofs,
            need_offsets,
            projected,
        }
    }
}

impl RefinementBatch {
    /// Price only the physical dependencies of the selected proof. If it
    /// loses, retain just the offsets needed to partition the surviving group.
    pub fn prepare<R: FetchDecode>(
        &mut self,
        request: &ExpansionRequest,
        scheduler: &IoScheduler,
        payload: impl FnOnce(&[usize], &mut dyn FnMut(ReadTarget) -> bool),
        mut describe: impl FnMut(&[usize], &[usize], &[usize]) -> VortexResult<Option<R>>,
    ) -> VortexResult<Option<R>> {
        let optional = if self.more_proofs {
            &[][..]
        } else {
            &self.later
        };
        let Some(read) = describe(&self.proofs, &self.fields, optional)? else {
            return Ok(None);
        };
        if (self.proofs.is_empty() && self.need_offsets)
            || request
                .evidence_policy()
                .admits_reads(scheduler, read.targets(), |visit| {
                    payload(&self.projected, visit)
                })
        {
            return Ok(Some(read));
        }
        self.more_proofs = false;
        self.proofs.clear();
        if !self.need_offsets {
            self.later.clear();
            return Ok(None);
        }
        self.fields.append(&mut self.later);
        self.fields.sort_unstable();
        describe(&[], &self.fields, &[])
    }

    /// Advance only after the selected evidence has been resolved. The
    /// decoder may already have picked up the remaining offsets passively.
    pub fn advance(
        &self,
        completed: &mut Vec<usize>,
        satisfied: impl FnOnce(&[usize]) -> bool,
    ) -> bool {
        if !self.more_proofs && satisfied(&self.later) {
            return false;
        }
        completed.extend_from_slice(&self.proofs);
        completed.sort_unstable();
        completed.dedup();
        true
    }
}
