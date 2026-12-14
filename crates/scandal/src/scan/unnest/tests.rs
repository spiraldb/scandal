mod differential;

use std::sync::Arc;

use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::dtype::{
    DType, Field, FieldMask, FieldNames, FieldPath, Nullability, StructFields,
};
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;
use vortex_mask::Mask;

use crate::compile::{EvidenceEvaluator, ScanProgram};
use crate::operator::scan::ScanRequest;
use crate::plan::{
    Chunking, ConstantLeaf, Emit, FieldMaskOps, FieldSource, Lambda, ListMapping, Plan, RowIdLeaf,
    RowSet, UnnestNullHandling, UnnestSpec, ZoneBounds, col, get_item, is_null, list_contains,
    list_transform, lit, not_eq, pack, root, var,
};
use crate::scan::{Scan, ScanOrder, ScanWorkerProgress};

use super::{ElementZones, try_resolve_unnest_list_target};

#[test]
fn element_zones_require_full_coverage_even_for_sparse_selections() {
    let rows = RowSet::from_ranges([0..1, 3..4, 5..6]);
    let gap = ZoneBounds::Ragged([0..2, 4..6].into());
    let short = ZoneBounds::Fixed {
        rows_per_zone: 2,
        row_count: 4,
    };
    for enclosing in [None, Some(6)] {
        assert!(ElementZones::new(6, enclosing, gap.clone(), &rows).is_none());
        assert!(ElementZones::new(6, enclosing, short.clone(), &rows).is_none());
    }
    // Complete statistics for a shorter field still omit the final element.
    assert!(ElementZones::new(4, Some(6), short, &rows).is_none());
}

#[test]
fn element_proofs_only_remove_selected_rows_in_matching_zones() {
    let rows = RowSet::from_ranges([1..3, 6..7]);
    let bounds = ZoneBounds::Fixed {
        rows_per_zone: 2,
        row_count: 8,
    };
    let mut zones = ElementZones::new(8, Some(8), bounds, &rows).unwrap();
    zones.falsify(&Mask::from_iter([true, true]));
    zones.falsify(&Mask::from_iter([true, false, true, false]));
    zones.falsify(&Mask::from_iter([true, false, false, true]));
    assert_eq!(zones.finish(rows), (RowSet::from_range(2..3), 2));
}

#[derive(Debug)]
struct ViewFields<const N: usize> {
    dtype: DType,
    columns: [Arc<Plan>; N],
    validity: Option<Arc<Plan>>,
}

impl<const N: usize> FieldSource for ViewFields<N> {
    fn validity(&self) -> VortexResult<Option<Arc<Plan>>> {
        Ok(self.validity.clone())
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        Ok(FieldMaskOps::resolve_struct_indices(&self.dtype, masks)
            .into_iter()
            .map(|i| (i, Arc::clone(&self.columns[i])))
            .collect())
    }
}

fn metadata<T: Into<Scalar>, const N: usize>(values: [T; N]) -> Arc<Plan> {
    let columns = values.map(|v| ConstantLeaf::new(v.into(), 1).into_plan());
    Plan::from_partitions(columns[0].dtype().clone(), columns.into())
}

#[test]
fn overlapping_views_replay_selected_elements_in_parent_order_across_pages() -> VortexResult<()> {
    // After skipping parent 1 the selected spans are 4..6, 0..2, 1..3, NULL, [].
    // Parent 4 has a nonempty physical span which validity must suppress.
    let parents = RowIdLeaf::new(0, 6).into_plan();
    let elements = RowIdLeaf::new(0, 6).into_plan();
    let views = Arc::new(Plan::List {
        row_count: 6,
        dtype: DType::List(Arc::new(elements.dtype().clone()), Nullability::Nullable),
        mapping: ListMapping::Views {
            offsets: metadata([4_u32, 3, 0, 1, 2, 0]),
            sizes: metadata([2_u32, 1, 2, 2, 3, 0]),
        },
        elements,
        validity: Some(metadata([true, true, true, true, false, true])),
    });
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["items", "id"]),
            vec![views.dtype().clone(), parents.dtype().clone()],
        ),
        Nullability::NonNullable,
    );
    let plan = Arc::new(Plan::Struct {
        row_count: 6,
        fields: Arc::new(ViewFields {
            validity: None,
            dtype: dtype.clone(),
            columns: [views, parents],
        }),
    });
    let path = FieldPath::from_name("items");
    assert!(try_resolve_unnest_list_target(&plan, &path)?.is_some());
    let mode = UnnestNullHandling::PreserveNullsAndEmpty;
    let virtual_dtype = UnnestSpec::virtual_row_dtype(&dtype, &path, mode)?;
    let spec = UnnestSpec::new(path, root().bind(&virtual_dtype)?).with_null_handling(mode);
    let filter = not_eq(col("id"), lit(1_u64)).bind(&dtype)?;
    let program = Arc::new(ScanProgram::compile_emit(Some(filter), Emit::unnest(spec)));
    for order in [ScanOrder::RowOrdered, ScanOrder::Reverse] {
        let mut expected = vec![
            (0, Some(4)),
            (0, Some(5)),
            (2, Some(0)),
            (2, Some(1)),
            (3, Some(1)),
            (3, Some(2)),
            (4, None),
            (5, None),
        ];
        if order == ScanOrder::Reverse {
            expected.reverse();
        }
        for max_rows in [1, 3, 5, 8] {
            let scan = Scan::builder(
                Arc::clone(&plan),
                ScanRequest::from_program(Arc::clone(&program)),
                order,
            )?
            .with_chunking(Chunking::Aligned { max_rows })
            .start();
            let actual = collect_rows(&scan, &virtual_dtype, max_rows)?;
            assert_eq!(actual, expected, "{order:?}, page size {max_rows}");
        }
    }
    Ok(())
}

fn collect_rows(
    scan: &Scan,
    virtual_dtype: &DType,
    max_rows: usize,
) -> VortexResult<Vec<(u64, Option<u64>)>> {
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let mut worker = scan.worker();
    let mut actual = Vec::new();
    for _ in 0..1024 {
        let batch = match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute()?)?;
                continue;
            }
            ScanWorkerProgress::Batch(batch) => batch,
            ScanWorkerProgress::Done => return Ok(actual),
            ScanWorkerProgress::Yield => continue,
            ScanWorkerProgress::Blocked(_) => vortex_error::vortex_bail!("resident list blocked"),
        };
        assert!(batch.len() <= max_rows);
        assert_eq!(batch.dtype(), virtual_dtype);
        let st = batch.execute::<StructArray>(&mut ctx)?;
        for row in 0..st.len() {
            let parent = st.unmasked_field(1).execute_scalar(row, &mut ctx)?;
            let item = st.unmasked_field(0).execute_scalar(row, &mut ctx)?;
            actual.push((
                parent.as_primitive().typed_value::<u64>().unwrap(),
                item.as_primitive().typed_value::<u64>(),
            ));
        }
    }
    vortex_error::vortex_bail!("resident list exceeded step limit")
}

#[test]
fn root_views_project_element_fields_instead_of_parent_fields() -> VortexResult<()> {
    let x = RowIdLeaf::new(10, 6).into_plan();
    let y = RowIdLeaf::new(20, 6).into_plan();
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["x", "y"]),
            vec![x.dtype().clone(), y.dtype().clone()],
        ),
        Nullability::NonNullable,
    );
    let elements = Arc::new(Plan::Struct {
        row_count: 6,
        fields: Arc::new(ViewFields {
            validity: None,
            dtype: dtype.clone(),
            columns: [x, y],
        }),
    });
    let views = Arc::new(Plan::List {
        row_count: 6,
        dtype: DType::List(Arc::new(dtype.clone()), Nullability::NonNullable),
        mapping: ListMapping::Views {
            offsets: metadata([4_u32, 3, 0, 1, 2, 0]),
            sizes: metadata([2_u32, 1, 2, 2, 3, 0]),
        },
        elements,
        validity: None,
    });
    let spec = UnnestSpec::new(FieldPath::root(), col("x").bind(&dtype)?)
        .with_element_filter(not_eq(col("y"), lit(22_u64)).bind(&dtype)?);
    let program = Arc::new(ScanProgram::compile_emit(None, Emit::unnest(spec)));
    let masks = &program.compiled_unnest().unwrap().masks;
    assert!(masks.parent_masks.is_empty());
    assert_eq!(
        masks.elem_project_masks,
        [FieldMask::Exact(FieldPath::from_name("x"))]
    );
    let scan = Scan::builder(
        views,
        ScanRequest::from_program(program),
        ScanOrder::RowOrdered,
    )?
    .with_chunking(Chunking::Aligned { max_rows: 3 })
    .start();
    let mut worker = scan.worker();
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let mut actual = Vec::new();
    loop {
        let batch = match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute()?)?;
                continue;
            }
            ScanWorkerProgress::Batch(batch) => batch,
            ScanWorkerProgress::Done => break,
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => continue,
        };
        for row in 0..batch.len() {
            actual.push(
                batch
                    .execute_scalar(row, &mut ctx)?
                    .as_primitive()
                    .typed_value::<u64>(),
            );
        }
    }
    assert_eq!(actual, [14, 15, 13, 10, 11, 11, 13, 14].map(Some));
    Ok(())
}

#[test]
fn preserve_nulls_distinguishes_a_null_struct_from_a_null_list() -> VortexResult<()> {
    let elements = RowIdLeaf::new(0, 6).into_plan();
    let views = Arc::new(Plan::List {
        row_count: 6,
        dtype: DType::List(Arc::new(elements.dtype().clone()), Nullability::Nullable),
        mapping: ListMapping::Views {
            offsets: metadata([0_u32, 1, 2, 3, 4, 5]),
            sizes: metadata([1_u32, 1, 2, 0, 1, 1]),
        },
        elements,
        validity: Some(metadata([true, false, true, true, true, false])),
    });
    let wrap = |name: &'static str, child: Arc<Plan>, validity: Option<Arc<Plan>>| {
        let nullable = if validity.is_some() {
            Nullability::Nullable
        } else {
            Nullability::NonNullable
        };
        let dtype = DType::Struct(
            StructFields::new(FieldNames::from([name]), vec![child.dtype().clone()]),
            nullable,
        );
        Arc::new(Plan::Struct {
            row_count: 6,
            fields: Arc::new(ViewFields {
                dtype,
                columns: [child],
                validity,
            }),
        })
    };
    let path = FieldPath::from_name("outer").push("items");
    let mode = UnnestNullHandling::PreserveNulls;
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    for direct in [true, false] {
        let items = if direct {
            Arc::clone(&views)
        } else {
            Plan::from_partitions(views.dtype().clone(), vec![Arc::clone(&views)])
        };
        let outer = wrap(
            "items",
            items,
            Some(metadata([false, true, true, true, false, true])),
        );
        let plan = wrap("outer", outer, None);
        assert_eq!(
            try_resolve_unnest_list_target(&plan, &path)?.is_some(),
            direct
        );
        let dtype = UnnestSpec::virtual_row_dtype(plan.dtype(), &path, mode)?;
        for filter in [false, true] {
            let mut spec =
                UnnestSpec::new(path.clone(), col("outer").bind(&dtype)?).with_null_handling(mode);
            if filter {
                spec = spec.with_post_filter(is_null(col("outer")).bind(&dtype)?);
            }
            let program = Arc::new(ScanProgram::compile_emit(None, Emit::unnest(spec)));
            assert!(
                program
                    .compiled_unnest()
                    .unwrap()
                    .masks
                    .parent_masks
                    .is_empty()
            );
            let scan = Scan::builder(
                Arc::clone(&plan),
                ScanRequest::from_program(program),
                ScanOrder::RowOrdered,
            )?
            .with_chunking(Chunking::Aligned { max_rows: 3 })
            .start();
            let mut worker = scan.worker();
            let mut actual = Vec::new();
            loop {
                let batch = match worker.step()? {
                    ScanWorkerProgress::Compute(work) => {
                        worker.complete(work.execute()?)?;
                        continue;
                    }
                    ScanWorkerProgress::Batch(batch) => batch,
                    ScanWorkerProgress::Done => break,
                    ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => continue,
                };
                for row in 0..batch.len() {
                    actual.push(batch.execute_scalar(row, &mut ctx)?.is_null());
                }
            }
            let expected = if filter {
                vec![true, true]
            } else {
                vec![true, false, false, false, true, false]
            };
            assert_eq!(actual, expected, "direct={direct}, post_filter={filter}");
        }
    }
    Ok(())
}

#[test]
fn partial_element_cache_keeps_nested_list_projections_in_one_decode() -> VortexResult<()> {
    let nn = Nullability::NonNullable;
    let value = RowIdLeaf::new(0, 1).into_plan().dtype().clone();
    let part = DType::Struct(
        StructFields::new(
            FieldNames::from(["x", "y"]),
            vec![value.clone(), value.clone()],
        ),
        nn,
    );
    let elem = DType::Struct(
        StructFields::new(
            FieldNames::from(["parts", "id"]),
            vec![DType::List(Arc::new(part), nn), value],
        ),
        nn,
    );
    let x = list_transform(col("parts"), Lambda::new(["p"], get_item("x", var("p")))?);
    let y = list_transform(col("parts"), Lambda::new(["p"], get_item("y", var("p")))?);
    let filter = list_contains(x.clone(), col("id")).bind(&elem)?;
    let projection = pack([("xs", x.clone()), ("ys", y), ("id", col("id"))], nn);
    for (expr, expected) in [
        (
            projection,
            vec![
                FieldMask::Exact(
                    FieldPath::from_name("parts")
                        .push(Field::ElementType)
                        .push("x"),
                ),
                FieldMask::Exact(
                    FieldPath::from_name("parts")
                        .push(Field::ElementType)
                        .push("y"),
                ),
            ],
        ),
        (x, vec![]),
        (root(), vec![FieldMask::All]),
    ] {
        let spec = UnnestSpec::new(FieldPath::root(), expr.bind(&elem)?)
            .with_element_filter(filter.clone());
        let program = ScanProgram::compile_emit(None, Emit::unnest(spec));
        assert_eq!(
            program
                .compiled_unnest()
                .unwrap()
                .masks
                .elem_remaining_project_masks,
            expected
        );
    }
    Ok(())
}
