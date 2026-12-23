//! Page index demand and scheduling in physical file coordinates.

use std::sync::Arc;

use vortex_array::dtype::DType;

use super::ExpansionRequest;
use crate::kernel::ObjectLatencyProfile;
use crate::kernel::morsel::{PageMorsels, PageTarget};
use crate::plan::{ColumnSelection, FieldMask, FieldOrdinal, FieldPath, LazyNode};

#[cfg(test)]
mod tests;

/// Which page indexes to acquire before exposing the file's groups.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PageIndexPlan {
    /// Do not request additional indexes.
    Skip,
    /// Only the offsets establishing the ordered key's legal cuts are mandatory.
    KeyOffsets(FieldOrdinal),
    /// A synchronous consumer needs the final layout at open.
    AtOpen,
    /// Resident bytes can be decoded now. Cold reads wait for group evidence.
    OnDemand,
}

impl PageIndexPlan {
    /// Inspect the file's resident ranges only when they can affect timing.
    pub fn at_open(self, resident: impl FnOnce() -> bool) -> bool {
        match self {
            Self::Skip => false,
            Self::KeyOffsets(_) | Self::AtOpen => true,
            Self::OnDemand => resident(),
        }
    }
}

impl ExpansionRequest {
    /// Physical projection plus fields that may receive tighter bounds.
    /// Keep nested paths intact when adding whole fields to a mask.
    #[must_use]
    pub fn open_columns(&self, dtype: &DType) -> ColumnSelection {
        let total = self.physical_columns();
        let zones = &self.requirements().dynamic_zone_cols;
        if zones.is_empty() || total.is_all() {
            return total;
        }
        if let Some(indices) = total.indices() {
            return ColumnSelection::from_indices(indices.iter().chain(zones).copied().collect());
        }
        let mut masks = total.to_field_masks(dtype);
        if let DType::Struct(fields, _) = dtype {
            for name in zones.iter().filter_map(|id| fields.field_name(id.0)) {
                let mask = FieldMask::Prefix(FieldPath::from_name(name.clone()));
                if !masks.contains(&mask) {
                    masks.push(mask);
                }
            }
        }
        ColumnSelection::from_masks(masks)
    }

    /// Only a proof at the finest granularity requires the key's page cuts.
    #[must_use]
    pub fn fine_order_key(&self) -> Option<FieldOrdinal> {
        self.requirements()
            .ordered
            .filter(|o| o.fine_zones)
            .map(|o| o.column)
    }

    fn hint_columns(&self, extra: &[FieldOrdinal]) -> Vec<FieldOrdinal> {
        let requirements = self.requirements();
        let mut columns = requirements.dynamic_zone_cols.clone();
        columns.extend(requirements.ordered.map(|order| order.column));
        columns.extend_from_slice(extra);
        columns.sort_unstable();
        columns.dedup();
        columns
    }

    /// Additional index inputs beyond the current predicates. Ranking hints
    /// alone never justify acquiring evidence.
    #[must_use]
    pub fn index_columns(&self) -> Vec<FieldOrdinal> {
        self.hint_columns(&[])
    }

    /// Additional types required for indexes and dictionary hints.
    #[must_use]
    pub fn schema_hint_columns(&self) -> Vec<FieldOrdinal> {
        self.hint_columns(&self.hints().dict_cols)
    }

    /// Select index acquisition independently of the file's retention policy.
    #[must_use]
    pub fn page_index_plan(&self) -> PageIndexPlan {
        if !self.may_read_page_indexes() {
            return self
                .fine_order_key()
                .map_or(PageIndexPlan::Skip, PageIndexPlan::KeyOffsets);
        }
        if self.requires_field_sources() {
            PageIndexPlan::AtOpen
        } else {
            PageIndexPlan::OnDemand
        }
    }

    /// Optional evidence can be declined independently of mandatory ordered cuts.
    #[must_use]
    pub fn may_read_page_indexes(&self) -> bool {
        self.evidence_policy != crate::scan::EvidencePolicy::SkipOptionalEvidence
    }

    /// Resolve the page sizing policy once for both index discovery and cutting.
    /// Fine ordered scans use their key's exact pages when available.
    #[must_use]
    pub fn page_morsels(
        &self,
        node: &dyn LazyNode,
        groups: usize,
        profile: Option<ObjectLatencyProfile>,
    ) -> PageMorsels {
        let hints = self.hints();
        let target = if let Some(order) = self.requirements().ordered {
            if order.fine_zones {
                PageTarget::Adaptive
            } else {
                PageTarget::Whole
            }
        } else if hints.random_access || (self.ranks_dynamic_zones() && groups <= 1) {
            PageTarget::Values(1)
        } else if self.can_answer_from_metadata(node) {
            PageTarget::Whole
        } else if let Some(rows) = hints.target_morsel_rows {
            PageTarget::Values(rows)
        } else if profile.is_some_and(|p| p.is_high_latency()) {
            PageTarget::Whole
        } else {
            PageTarget::Adaptive
        };
        PageMorsels {
            workers: hints.expected_workers.max(1),
            target,
        }
    }
}

/// Physical availability of indexes for one group. Queries inspect
/// existing metadata only and must never request bytes.
pub trait PageIndexResidency {
    /// All requested entries are available without storage I/O.
    fn all_resident(&self) -> bool;
    /// The provider already holds both statistics and offsets for this leaf.
    fn decoded(&self, leaf: usize) -> bool;
    /// Statistics and offsets can both be decoded from resident bytes.
    fn local_pair(&self, leaf: usize) -> bool;
    /// The leaf has page locations and reading them requires a transfer.
    fn cold_offset(&self, leaf: usize) -> bool;
}

/// Sorted physical leaves still eligible for one group. A statistics
/// read requires the corresponding page locations as well.
#[derive(Debug)]
pub struct PageIndexBatch {
    /// Leaves whose statistics may supply a proof.
    pub statistics: Arc<[usize]>,
    /// Leaves whose page locations may be needed for proof or projection.
    pub offsets: Arc<[usize]>,
    // Even an empty read can consume resident proofs. Provider presence
    // therefore cannot tell us whether this phase has already run.
    initial: bool,
}

impl PageIndexBatch {
    /// Start with the file's unread, sorted index leaves.
    #[must_use]
    pub fn new(statistics: Arc<[usize]>, offsets: Arc<[usize]>) -> Self {
        Self {
            statistics,
            offsets,
            initial: true,
        }
    }

    /// Intersect sorted group demand with this offer. A residual request
    /// cannot reintroduce a resident index or restart a completed phase.
    #[must_use]
    pub fn residual(&self, statistics: &[usize], offsets: &[usize]) -> Self {
        let remaining = |offered: &[usize], needed: &[usize]| {
            needed
                .iter()
                .copied()
                .filter(|i| offered.binary_search(i).is_ok())
                .collect()
        };
        Self {
            statistics: remaining(&self.statistics, statistics),
            offsets: remaining(&self.offsets, offsets),
            initial: self.initial,
        }
    }

    /// Split into the next read and work that can wait for its proofs.
    /// Try decoded or local evidence once, then cold predicate inputs,
    /// then projection locations. Keep free projection offsets in the batch.
    #[must_use]
    pub fn split(
        &self,
        request: &ExpansionRequest,
        filters: &[usize],
        group: &impl PageIndexResidency,
    ) -> Option<(Self, Self)> {
        if request.open_conjuncts().is_empty() || filters.is_empty() || self.offsets.is_empty() {
            return None;
        }
        let next = |statistics, offsets| Self {
            statistics,
            offsets,
            initial: false,
        };
        if self.initial {
            if group.all_resident() {
                return None;
            }
            // Find the first resident pair without allocating on an all-cold group.
            if let Some(first) = self
                .statistics
                .iter()
                .position(|&leaf| group.local_pair(leaf))
            {
                let mut now = vec![self.statistics[first]];
                let mut later = self.statistics[..first].to_vec();
                for &leaf in &self.statistics[first + 1..] {
                    if group.local_pair(leaf) {
                        now.push(leaf);
                    } else {
                        later.push(leaf);
                    }
                }
                let (locations, pending): (Vec<_>, Vec<_>) = self
                    .offsets
                    .iter()
                    .copied()
                    .partition(|leaf| now.binary_search(leaf).is_ok());
                return Some((
                    next(now.into(), locations.into()),
                    next(later.into(), pending.into()),
                ));
            }
            if filters.iter().any(|&leaf| group.decoded(leaf)) {
                return Some((
                    next(Arc::from([]), Arc::from([])),
                    next(Arc::clone(&self.statistics), Arc::clone(&self.offsets)),
                ));
            }
        }
        if self.statistics.is_empty() {
            return None;
        }
        let (keys, payload): (Vec<_>, Vec<_>) = self
            .offsets
            .iter()
            .copied()
            .partition(|leaf| filters.binary_search(leaf).is_ok());
        if !payload.iter().any(|&leaf| group.cold_offset(leaf)) {
            return None;
        }
        Some((
            next(Arc::clone(&self.statistics), keys.into()),
            next(Arc::from([]), payload.into()),
        ))
    }
}
