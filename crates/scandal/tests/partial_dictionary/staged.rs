//! Dictionary evaluation cannot decode list values until their offsets are resolved.

use std::sync::Arc;

use parking_lot::Mutex;
use scandal::compile::evidence::ZoneFacts;
use scandal::compile::{DictPushdownCompiler, DictPushdownEligibility, ZoneStats};
use scandal::kernel::LateMaterializationMode;
use scandal::operator::scan::ScanRequest;
use scandal::plan::{
    ColMask, ConstantLeaf, FieldId, ListMapping, Plan, RowIdLeaf, ShareId, ZoneBounds, col, gt, lit,
};
use vortex_array::dtype::{DType, FieldNames, Nullability, StructFields};
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;
use vortex_functions::expr::list_length;

use super::fixture::{Fields, Fixture, Work, Zones};

fn integers(values: &[u64]) -> Arc<Plan> {
    Plan::from_partitions(
        Scalar::from(0_u64).dtype().clone(),
        values
            .iter()
            .map(|&n| ConstantLeaf::new(Scalar::from(n), 1).into_plan())
            .collect(),
    )
}

#[test]
fn list_dictionary_resolves_offsets_before_filtering() -> VortexResult<()> {
    // The value table is [[], [10], [11, 12]]. Both outer zones include
    // an empty list. The middle zone has exact length bounds [1, 2].
    let elements = RowIdLeaf::new(10, 3).into_plan();
    let values = Arc::new(Plan::List {
        row_count: 3,
        dtype: DType::List(Arc::new(elements.dtype().clone()), Nullability::NonNullable),
        mapping: ListMapping::Offsets(integers(&[0, 0, 1, 3])),
        validity: None,
        elements,
    });
    let codes = integers(&[0, 2, 1, 2, 0, 1]);
    let label = Arc::new(Plan::dict(codes, values, true, ShareId(42)));
    let ids = RowIdLeaf::new(0, 6).into_plan();
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["id", "label"]),
            vec![ids.dtype().clone(), label.dtype().clone()],
        ),
        Nullability::NonNullable,
    );
    let data = Arc::new(Plan::Struct {
        row_count: 6,
        fields: Arc::new(Fields {
            dtype: dtype.clone(),
            columns: [ids, label],
            validity: None,
        }),
    });
    let length = list_length(col("label"));
    let predicate = gt(length.clone(), lit(0_u64)).bind(&dtype)?;
    assert_eq!(
        DictPushdownCompiler::check(&predicate),
        DictPushdownEligibility::Eligible(FieldId(1))
    );
    let request = ScanRequest::project_columns(
        &dtype,
        Some(predicate),
        ColMask::from_indices(vec![FieldId(0)]),
    )?;
    let middle = ZoneStats {
        min: Some(Scalar::from(1_u64)),
        max: Some(Scalar::from(2_u64)),
        null_count: Some(0),
        nan_count: Some(0),
        is_exact: true,
    };
    let facts = ZoneFacts::column(
        ZoneBounds::Fixed {
            rows_per_zone: 2,
            row_count: 6,
        },
        length.bind(&dtype)?,
        vec![None, Some(middle), None],
    )?;
    let partial = Arc::new(Plan::zoned(
        Arc::clone(&data),
        Arc::new(Zones(Arc::new(facts))),
    ));
    for (plan, proven) in [(data, 0), (partial, 2)] {
        for enabled in [false, true] {
            let trace = Arc::new(Mutex::new(Work::default()));
            let fixture = Fixture {
                plan: Arc::clone(&plan),
                request: request.clone(),
                trace: Some(Arc::clone(&trace)),
                labels: Vec::new(),
                expected: vec![(1, 2), (2, 1), (3, 2), (5, 1)],
                project: false,
            };
            fixture.drive(None, enabled, LateMaterializationMode::AlwaysLate)?;
            let work = trace.lock();
            assert_eq!(work.proven, proven);
            assert_eq!(work.exact, 6 - proven);
            assert_eq!(work.matches, 4 - proven);
        }
    }
    Ok(())
}
