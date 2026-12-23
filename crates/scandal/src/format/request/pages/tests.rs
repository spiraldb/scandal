use std::sync::Arc;

use vortex_array::dtype::{DType, Nullability, PType, StructFields};
use vortex_error::VortexResult;

use super::{PageIndexBatch, PageIndexPlan, PageIndexResidency};
use crate::compile::EvidenceEvaluator;
use crate::format::{OrderedScanRequirement, ScanHints, ScanRequirements};
use crate::operator::scan::{EvidencePolicy, ScanRequest};
use crate::plan::{ColumnSelection, Emit, FieldMask, FieldOrdinal, FieldPath, bound};

#[test]
fn nested_projection_keeps_dynamic_fields_separate_from_schema_hints() -> VortexResult<()> {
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
        request.schema_hint_columns(),
        [FieldOrdinal(1), FieldOrdinal(2)]
    );
    assert_eq!(
        request.open_columns(&dtype),
        ColumnSelection::from_masks(vec![path, FieldMask::Prefix(FieldPath::from_name("key"))])
    );
    Ok(())
}

#[test]
fn optional_evidence_bypass_preserves_only_mandatory_ordered_cuts() {
    let mut request = ScanRequest::new(None, Emit::project_all(&DType::Null))
        .for_expansion(EvidenceEvaluator::default_session());
    let plan = request.page_index_plan();
    assert!(!plan.at_open(|| false));
    assert!(plan.at_open(|| true));
    request.request.hints.random_access = true;
    assert!(request.page_index_plan().at_open(|| unreachable!()));
    request.evidence_policy = EvidencePolicy::SkipOptionalEvidence;
    for fine_zones in [false, true] {
        let key = FieldOrdinal(2);
        request.request.requirements.ordered = Some(OrderedScanRequirement {
            column: key,
            descending: false,
            verify_within_zones: false,
            fine_zones,
        });
        request.request.requirements.dynamic_zone_cols = vec![key];
        assert_eq!(request.index_columns(), [key]);
        let plan = request.page_index_plan();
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

struct Group {
    decoded: Option<usize>,
    local: Option<usize>,
    cold_payload: bool,
}

impl PageIndexResidency for Group {
    fn all_resident(&self) -> bool {
        false
    }

    fn decoded(&self, leaf: usize) -> bool {
        self.decoded == Some(leaf)
    }

    fn local_pair(&self, leaf: usize) -> bool {
        self.local == Some(leaf)
    }

    fn cold_offset(&self, leaf: usize) -> bool {
        leaf == 2 && self.cold_payload
    }
}

#[test]
fn resident_proof_then_cold_predicate_then_payload_terminates() -> VortexResult<()> {
    let dtype = DType::Struct(
        StructFields::new(
            ["key", "other", "payload"].into(),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable); 3],
        ),
        Nullability::NonNullable,
    );
    let predicate = bound::lt(
        bound::col("key", dtype.clone()),
        bound::col("other", dtype.clone()),
    );
    let request = ScanRequest::project_columns(&dtype, Some(predicate), ColumnSelection::all())?
        .for_expansion(EvidenceEvaluator::default_session());
    for decoded in [false, true] {
        let group = Group {
            decoded: decoded.then_some(0),
            local: (!decoded).then_some(0),
            cold_payload: true,
        };
        let split = |batch: &PageIndexBatch| batch.split(&request, &[0, 1], &group);
        let start = usize::from(decoded);
        let offered =
            PageIndexBatch::new(Arc::from(&[0, 1][start..]), Arc::from(&[0, 1, 2][start..]));
        let (resident, later) = split(&offered).expect("use resident key first");
        assert_eq!(resident.statistics.as_ref(), &[0][start..]);
        assert_eq!(resident.offsets.as_ref(), &[0][start..]);
        let remaining = later.residual(&[0, 1], &[0, 1, 2]);
        let (predicate, payload) = split(&remaining).expect("read remaining predicate");
        assert_eq!(predicate.statistics.as_ref(), [1]);
        assert_eq!(predicate.offsets.as_ref(), [1]);
        assert!(payload.statistics.is_empty());
        assert_eq!(payload.offsets.as_ref(), [2]);
        assert!(split(&payload).is_none());
        let free = Group {
            cold_payload: false,
            ..group
        };
        assert!(remaining.split(&request, &[0, 1], &free).is_none());
    }
    Ok(())
}
