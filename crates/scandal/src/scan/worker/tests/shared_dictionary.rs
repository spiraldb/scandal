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
            let name = Arc::new(Plan::dict(codes, Arc::clone(&values), ShareId(7)));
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

#[derive(Debug)]
struct CutoffDynamicSource {
    generation: AtomicU64,
    cutoff: Mutex<&'static str>,
}

impl fmt::Display for CutoffDynamicSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "cutoff_dyn")
    }
}

impl DynamicExpressionSource for CutoffDynamicSource {
    fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    fn current(&self, scope: &DType) -> VortexResult<BoundExpression> {
        let cutoff = *self.cutoff.lock();
        lt(get_item("0", root()), lit(cutoff)).bind(scope)
    }
}

#[test]
fn static_and_dynamic_dict_conjuncts_push_down_and_follow_dyn_gen() -> VortexResult<()> {
    use vortex_array::scalar_fn::builtin::boolean::Boolean;
    use vortex_array::scalar_fn::builtin::operators::BooleanOperator;

    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["name"]),
            vec![DType::Utf8(Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let (values, _, val_decodes, _) =
        TrackingLeaf::new(VarBinViewArray::from_iter_str(["", "a", "b", "c", "d"]).into_array());
    let (codes_0, _, _, _) =
        TrackingLeaf::new(PrimitiveArray::from_iter([0_u16, 1, 2, 0, 3, 4]).into_array());
    let (codes_1, _, _, _) =
        TrackingLeaf::new(PrimitiveArray::from_iter([4_u16, 3, 2, 1, 0, 0]).into_array());

    let part_0 = Arc::new(Plan::Struct {
        row_count: 6,
        fields: Arc::new(VecFieldSource {
            dtype: dtype.clone(),
            cols: vec![Arc::new(Plan::dict(
                codes_0,
                Arc::clone(&values),
                ShareId(9),
            ))],
        }),
    });
    let part_1 = Arc::new(Plan::Struct {
        row_count: 6,
        fields: Arc::new(VecFieldSource {
            dtype: dtype.clone(),
            cols: vec![Arc::new(Plan::dict(
                codes_1,
                Arc::clone(&values),
                ShareId(9),
            ))],
        }),
    });

    let dyn_source = Arc::new(CutoffDynamicSource {
        generation: AtomicU64::new(0),
        cutoff: Mutex::new("d"),
    });
    let dyn_pred = DynamicExpression.try_new_bound_expr(
        DynamicExpressionOptions::new(Arc::clone(&dyn_source) as Arc<dyn DynamicExpressionSource>),
        vec![col("name").bind(&dtype)?],
    )?;
    let static_pred = not_eq(col("name"), lit("")).bind(&dtype)?;
    let filter_expr =
        Boolean.try_new_bound_expr(BooleanOperator::And, vec![static_pred, dyn_pred])?;
    let request = ScanRequest::project_columns(
        &dtype,
        Some(filter_expr),
        ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
    )?;
    let scan = Scan::builder(
        Plan::from_partitions(dtype, vec![part_0, part_1]),
        request,
        ScanOrder::RowOrdered,
    )?
    .start();
    let mut worker = scan.worker();
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let mut got = Vec::new();
    let mut saw_first = false;
    loop {
        match worker.step_inline()? {
            ScanWorkerProgress::Batch(arr) => {
                let st = arr.execute::<StructArray>(&mut ctx)?;
                let strs = st
                    .unmasked_field(0)
                    .clone()
                    .execute::<VarBinViewArray>(&mut ctx)?;
                for i in 0..strs.len() {
                    let s = strs.execute_scalar(i, &mut ctx)?;
                    got.push(s.as_utf8().value().unwrap().to_owned());
                }
                if !saw_first {
                    saw_first = true;
                    // Tighten cutoff after part_0: part_1 must NOT see stale `name < "d"`.
                    *dyn_source.cutoff.lock() = "b";
                    dyn_source.generation.fetch_add(1, Ordering::Release);
                }
            }
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            ScanWorkerProgress::Done => break,
            ScanWorkerProgress::Compute(_) => unreachable!(),
        }
    }
    let got_str: Vec<&str> = got.iter().map(|s| s.as_str()).collect();
    // part_0 with name <> '' AND name < 'd' -> ["a", "b", "c"]
    // part_1 with name <> '' AND name < 'b' -> ["a"]
    assert_eq!(got_str, ["a", "b", "c", "a"]);
    // Both static `<> ''` on part_0 and dynamic `< 'b'` on part_1 share the
    // single decoded `Shared(values)` array via `CanonicalSlots::get_or_decode_values`
    // (1 decode total), while dynamic cutoffs are still re-evaluated under
    // `dyn_gen=1` so no stale `name < 'd'` mask is reused.
    assert_eq!(val_decodes.load(Ordering::Relaxed), 1);
    Ok(())
}
