use super::*;

#[derive(Debug)]
struct SynthesizingListAndAsyncLeafTable {
    dtype: DType,
    offsets_arr: ArrayRef,
    elems_arr: ArrayRef,
    async_leaf_arr: ArrayRef,
}

impl FieldSource for SynthesizingListAndAsyncLeafTable {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        // Synthesizes brand-new `Arc<Plan::List>` and `Arc<Plan::AsyncLeaf>` allocations on EVERY call!
        let mut out = Vec::new();
        for idx in masks.resolve_struct_indices(&self.dtype) {
            match idx {
                0 => {
                    let list_dt = DType::List(
                        Arc::new(self.elems_arr.dtype().clone()),
                        Nullability::NonNullable,
                    );
                    let fresh_offsets = TrackingLeaf::new(self.offsets_arr.clone()).0;
                    let fresh_elems = TrackingLeaf::new(self.elems_arr.clone()).0;
                    out.push((
                        0,
                        Arc::new(Plan::List {
                            row_count: (self.offsets_arr.len() - 1) as u64,
                            dtype: list_dt,
                            mapping: ListMapping::Offsets(fresh_offsets),
                            elements: fresh_elems,
                            validity: None,
                        }),
                    ));
                }
                1 => {
                    out.push((
                        1,
                        Arc::new(Plan::AsyncLeaf(Arc::new(FreshAsyncLeaf(
                            self.async_leaf_arr.clone(),
                        )))),
                    ));
                }
                _ => {}
            }
        }
        Ok(out)
    }
}

#[test]
fn wave1_synthesizing_field_source_hits_structural_list_and_async_leaf_caches() -> VortexResult<()>
{
    let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
    let list_dt = DType::List(
        Arc::new(DType::Primitive(PType::I64, Nullability::NonNullable)),
        Nullability::NonNullable,
    );
    let dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["items", "async_leaf_val"]),
            vec![
                list_dt,
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let plan = Arc::new(Plan::Struct {
        row_count: 3,
        fields: Arc::new(SynthesizingListAndAsyncLeafTable {
            dtype: dt.clone(),
            offsets_arr: PrimitiveArray::from_iter([0_u32, 2, 3, 5]).into_array(),
            elems_arr: PrimitiveArray::from_iter([10_i64, 20, 30, 40, 50]).into_array(),
            async_leaf_arr: PrimitiveArray::from_iter([100_i64, 200, 300]).into_array(),
        }),
    });

    let request = ScanRequest::new(None, Emit::Project(root().bind(&dt)?));
    let (batches, _) = collect_all_batches(&Scan::open(plan, request, ScanOrder::RowOrdered)?)?;
    let total_rows: usize = batches.iter().map(ArrayRef::len).sum();
    assert_eq!(total_rows, 3);
    let st = batches[0].clone().execute::<StructArray>(&mut ctx)?;
    let nv = st
        .unmasked_field(1)
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(nv.as_slice::<i64>(), &[100, 200, 300]);
    Ok(())
}
