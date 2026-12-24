//! Parquet page-index demand and morsel sizing derived from [`ExpansionRequest`].

use scandal::format::ExpansionRequest;
use scandal::kernel::ObjectLatencyProfile;
use scandal::operator::scan::EvidencePolicy;
use scandal::plan::{ColumnSelection, FieldMask, FieldOrdinal, FieldPath, LazyNode};
use vortex_array::dtype::DType;

use crate::page_index::{PageMorsels, PageTarget};

/// Which page indexes to acquire before exposing a Parquet file's row groups.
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

/// Parquet-specific page-index and morsel planning helpers over [`ExpansionRequest`].
pub(crate) trait ParquetRequestExt {
    fn open_columns(&self, dtype: &DType) -> ColumnSelection;
    fn fine_order_key(&self) -> Option<FieldOrdinal>;
    fn index_columns(&self) -> Vec<FieldOrdinal>;
    fn may_read_page_indexes(&self) -> bool;
    fn page_index_plan(&self) -> PageIndexPlan;
    fn page_morsels(
        &self,
        node: &dyn LazyNode,
        groups: usize,
        profile: Option<ObjectLatencyProfile>,
    ) -> PageMorsels;
}

impl ParquetRequestExt for ExpansionRequest {
    fn open_columns(&self, dtype: &DType) -> ColumnSelection {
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

    fn fine_order_key(&self) -> Option<FieldOrdinal> {
        self.requirements()
            .ordered
            .filter(|o| o.fine_zones)
            .map(|o| o.column)
    }

    fn index_columns(&self) -> Vec<FieldOrdinal> {
        let requirements = self.requirements();
        let mut columns = requirements.dynamic_zone_cols.clone();
        columns.extend(requirements.ordered.map(|order| order.column));
        columns.sort_unstable();
        columns.dedup();
        columns
    }

    fn may_read_page_indexes(&self) -> bool {
        self.evidence_policy() != EvidencePolicy::SkipOptionalEvidence
    }

    fn page_index_plan(&self) -> PageIndexPlan {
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

    fn page_morsels(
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

#[cfg(test)]
mod tests {
    use scandal::compile::EvidenceEvaluator;
    use scandal::format::{OrderedScanRequirement, ScanHints, ScanRequirements};
    use scandal::operator::scan::{EvidencePolicy, ScanRequest};
    use scandal::plan::{ColumnSelection, Emit, FieldMask, FieldOrdinal, FieldPath};
    use vortex_array::dtype::{DType, Nullability, PType, StructFields};
    use vortex_error::VortexResult;

    use super::{PageIndexPlan, ParquetRequestExt};

    #[test]
    fn nested_projection_keeps_dynamic_fields_in_open_columns() -> VortexResult<()> {
        let number = DType::Primitive(PType::I64, Nullability::NonNullable);
        let nested = DType::Struct(
            StructFields::new(["x", "y"].into(), vec![number.clone(); 2]),
            Nullability::NonNullable,
        );
        let dtype = DType::Struct(
            StructFields::new(
                ["data", "key", "code"].into(),
                vec![nested, number.clone(), number],
            ),
            Nullability::NonNullable,
        );
        let path = FieldMask::Exact(FieldPath::from_name("data").push("x"));
        let request = ScanRequest::project_masks(&dtype, None, std::slice::from_ref(&path))?
            .with_hints(ScanHints {
                dict_cols: vec![FieldOrdinal(2), FieldOrdinal(1)],
                ..Default::default()
            })
            .with_requirements(ScanRequirements {
                dynamic_zone_cols: vec![FieldOrdinal(1); 2],
                ..Default::default()
            })
            .for_expansion(EvidenceEvaluator::default_session());
        assert_eq!(request.index_columns(), [FieldOrdinal(1)]);
        assert_eq!(
            request.open_columns(&dtype),
            ColumnSelection::from_masks(vec![path, FieldMask::Prefix(FieldPath::from_name("key"))])
        );
        Ok(())
    }

    #[test]
    fn optional_evidence_bypass_preserves_only_mandatory_ordered_cuts() {
        let request = ScanRequest::new(None, Emit::project_all(&DType::Null))
            .for_expansion(EvidenceEvaluator::default_session());
        let plan = request.page_index_plan();
        assert!(!plan.at_open(|| false));
        assert!(plan.at_open(|| true));
        let random_req = ScanRequest::new(None, Emit::project_all(&DType::Null))
            .with_hints(ScanHints {
                random_access: true,
                ..Default::default()
            })
            .for_expansion(EvidenceEvaluator::default_session());
        assert!(random_req.page_index_plan().at_open(|| unreachable!()));
        for fine_zones in [false, true] {
            let key = FieldOrdinal(2);
            let ordered = ScanRequest::new(None, Emit::project_all(&DType::Null))
                .with_requirements(ScanRequirements {
                    ordered: Some(OrderedScanRequirement {
                        column: key,
                        descending: false,
                        verify_within_zones: false,
                        fine_zones,
                    }),
                    dynamic_zone_cols: vec![key],
                    ..Default::default()
                })
                .for_expansion(EvidenceEvaluator::default_session())
                .with_evidence_policy(EvidencePolicy::SkipOptionalEvidence);
            assert_eq!(ordered.index_columns(), [key]);
            let plan = ordered.page_index_plan();
            assert_eq!(plan.at_open(|| unreachable!()), fine_zones);
            assert_eq!(
                plan,
                if fine_zones {
                    PageIndexPlan::KeyOffsets(key)
                } else {
                    PageIndexPlan::Skip
                }
            );
        }
    }
}
