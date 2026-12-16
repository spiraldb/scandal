use super::*;
use crate::plan::like;
use crate::scan::compute::RETAINED_DICT_EVALS;

#[test]
fn like_conjuncts_share_values_but_keep_each_morsels_code_order() -> VortexResult<()> {
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["name", "id"]),
            vec![
                DType::Utf8(Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let mut parts = Vec::new();
    let mut values_counts = Vec::new();
    let mut codes_counts = Vec::new();
    for names in [["ax", "by", "ay", "bx"], ["by", "ax", "bx", "ay"]] {
        let (values, _, decodes, _) =
            TrackingLeaf::new(VarBinViewArray::from_iter_str(names).into_array());
        values_counts.push(decodes);
        for codes in [[2_u16, 1, 0, 3], [0, 3, 2, 1]] {
            let (codes, _, decodes, _) =
                TrackingLeaf::new(PrimitiveArray::from_iter(codes).into_array());
            codes_counts.push(decodes);
            let name = Arc::new(Plan::dict(codes, Arc::clone(&values), true, ShareId(7)));
            let id =
                TrackingLeaf::new(PrimitiveArray::from_iter([10_i64, 11, 12, 13]).into_array()).0;
            parts.push(Arc::new(Plan::Struct {
                row_count: 4,
                fields: Arc::new(VecFieldSource {
                    dtype: dtype.clone(),
                    cols: vec![name, id],
                }),
            }));
        }
    }
    let pred = and(like(col("name"), lit("a%")), like(col("name"), lit("%x"))).bind(&dtype)?;
    let request = ScanRequest::project_columns(
        &dtype,
        Some(pred),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?;
    let scan = Scan::builder(
        Plan::from_partitions(dtype, parts),
        request,
        ScanOrder::RowOrdered,
    )?
    .start();
    let mut worker = scan.worker();
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let mut got = Vec::new();
    RETAINED_DICT_EVALS.set(0);
    loop {
        match worker.step_inline()? {
            ScanWorkerProgress::Batch(arr) => {
                let st = arr.execute::<StructArray>(&mut ctx)?;
                got.extend_from_slice(
                    st.unmasked_field(0)
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)?
                        .as_slice::<i64>(),
                );
            }
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            ScanWorkerProgress::Done => break,
            ScanWorkerProgress::Compute(_) => unreachable!(),
        }
    }
    assert_eq!(got, [12, 10, 11, 13]);
    for count in values_counts.into_iter().chain(codes_counts) {
        assert_eq!(count.load(Ordering::Relaxed), 1);
    }
    // The final worker closes the cache at EOF. Count actual evaluations
    // inside the cache initializer, one per distinct values identity.
    assert_eq!(RETAINED_DICT_EVALS.get(), 2);
    Ok(())
}
