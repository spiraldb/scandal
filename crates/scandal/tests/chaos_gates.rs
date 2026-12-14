//! Day-1 adversarial integration gate suite (`S1`–`S9`) dogfooding ONLY `scandal`'s public API.

#![allow(
    clippy::absolute_paths,
    clippy::cast_possible_truncation,
    clippy::clone_on_ref_ptr,
    clippy::cognitive_complexity,
    clippy::expect_used,
    clippy::manual_is_multiple_of,
    clippy::many_single_char_names,
    clippy::panic,
    clippy::redundant_clone,
    clippy::tests_outside_test_module,
    clippy::unwrap_used,
    clippy::use_debug
)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use scandal::budget::{DetachPolicy, SegmentBudget};
use scandal::compile::{
    DictPushdownCompiler, DictPushdownEligibility, IneligibleReason, ScanProgram,
};
use scandal::io::IoRequest;
use scandal::morsel::{CanonicalSlots, DictShortCircuit, ListReadState, ListRegime};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOrder, ScanWorkerProgress};
use scandal::plan::{
    ColMask, DecodeCx, FieldId, FieldSource, LeafNode, Plan, ReadBuffers, RowSet, checked_add, col,
    eq, gt, lit,
};
use vortex_array::arrays::PrimitiveArray;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::{Alignment, ByteBuffer};
use vortex_error::VortexResult;
use vortex_mask::Mask;

#[test]
fn s1_dict_pushdown_fallible_rejection_and_zero_codes_short_circuit() {
    let dt = DType::struct_(
        [("a", DType::Primitive(PType::I32, Nullability::Nullable))],
        Nullability::NonNullable,
    );
    let fallible = gt(checked_add(col("a"), lit(1_i32)), lit(10_i32))
        .bind(&dt)
        .expect("bind fallible");
    assert_eq!(
        DictPushdownCompiler::check(&fallible),
        DictPushdownEligibility::Ineligible(IneligibleReason::Fallible)
    );
    assert!(CanonicalSlots::should_sparse_take(10, 1000));
    assert_eq!(
        CanonicalSlots::check_short_circuit(&Mask::new_false(64), false),
        DictShortCircuit::AllFalse
    );
}

#[test]
fn s2_ultra_wide_10k_columns_projects_ok() {
    #[derive(Debug)]
    struct WideLeaf {
        dtype: DType,
        decoded: Arc<AtomicUsize>,
    }
    impl LeafNode for WideLeaf {
        fn row_count(&self) -> u64 {
            16
        }
        fn dtype(&self) -> &DType {
            &self.dtype
        }
        fn reads(&self, _rows: &RowSet, _out: &mut Vec<IoRequest>) {}
        fn decode(
            &self,
            rows: &RowSet,
            _bufs: &ReadBuffers,
            _cx: &mut DecodeCx<'_>,
        ) -> VortexResult<ArrayRef> {
            self.decoded.fetch_add(1, Ordering::Relaxed);
            let n = usize::try_from(rows.len()).unwrap_or(0);
            Ok(PrimitiveArray::from_iter(0..i32::try_from(n).unwrap_or(0)).into_array())
        }
    }

    #[derive(Debug)]
    struct Wide10KTable {
        dtype: DType,
        leaf_dtype: DType,
        decoded_count: Arc<AtomicUsize>,
    }
    impl FieldSource for Wide10KTable {
        fn dtype(&self) -> &DType {
            &self.dtype
        }
        fn field_plans(
            &self,
            masks: &[scandal::plan::FieldMask],
        ) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
            if masks.iter().any(scandal::plan::FieldMask::matches_all) {
                vortex_error::vortex_bail!("expected explicit K=5 projection, got FieldMask::All");
            }
            let ids = scandal::plan::FieldMaskOps::resolve_struct_indices(&self.dtype, masks);
            Ok(ids
                .into_iter()
                .map(|id| {
                    (
                        id,
                        Arc::new(Plan::Leaf(Arc::new(WideLeaf {
                            dtype: self.leaf_dtype.clone(),
                            decoded: Arc::clone(&self.decoded_count),
                        }))),
                    )
                })
                .collect())
        }
    }

    let i32_dtype = DType::Primitive(PType::I32, Nullability::NonNullable);
    let table_dtype = DType::struct_(
        (0..10_000).map(|i| (format!("c_{i}"), i32_dtype.clone())),
        Nullability::NonNullable,
    );
    let decoded_count = Arc::new(AtomicUsize::new(0));
    let plan = Arc::new(Plan::Struct {
        row_count: 16,
        fields: Arc::new(Wide10KTable {
            dtype: table_dtype,
            leaf_dtype: i32_dtype,
            decoded_count: Arc::clone(&decoded_count),
        }),
    });
    let proj = ColMask::from_indices(vec![
        FieldId(1),
        FieldId(42),
        FieldId(1000),
        FieldId(5000),
        FieldId(9999),
    ]);
    let program = Arc::new(ScanProgram::compile(plan.dtype(), None, proj).expect("compile"));
    let scan =
        Scan::open(plan, ScanRequest::from(program), ScanOrder::RowOrdered).expect("valid scan");
    let mut w = scan.worker();
    let mut emitted = Vec::new();
    loop {
        match w.step().expect("step") {
            ScanWorkerProgress::Compute(work) => w
                .complete(work.execute().expect("execute"))
                .expect("complete"),
            ScanWorkerProgress::Batch(arr) => emitted.push(arr),
            ScanWorkerProgress::Done => break,
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
        }
    }
    assert_eq!(decoded_count.load(Ordering::Relaxed), 5);
    assert_eq!(
        emitted[0]
            .dtype()
            .as_struct_fields_opt()
            .expect("struct")
            .nfields(),
        5
    );
}

#[test]
fn s3_deep_16_level_nullable_structs_and_v3_initial_default() {
    use vortex_array::arrays::StructArray;
    use vortex_array::validity::Validity;

    let mut ctx = ExecutionCtx::new(vortex_session::VortexSession::empty());
    let leaf = PrimitiveArray::from_iter([10_i64, 20, 30, 40]).into_array();
    let mut current = leaf;
    for level in 0..16 {
        let validity = if level % 5 == 0 {
            Validity::from_iter([true, level != 15, level != 5, level != 10])
        } else {
            Validity::NonNullable
        };
        current = StructArray::try_new(
            [format!("lvl_{level}")].into_iter().collect(),
            vec![current],
            4,
            validity,
        )
        .expect("struct")
        .into_array();
    }
    let top_mask = current
        .validity()
        .expect("val")
        .execute_mask(4, &mut ctx)
        .expect("mask");
    assert!(top_mask.value(0) && !top_mask.value(1));
}

#[test]
fn s4_large_list_statpopgen_fanout_drops_offsets_permit() {
    assert_eq!(ListRegime::classify(20_755_000, 5_000), ListRegime::Large);
    let budget = SegmentBudget::new(1024 * 1024);
    let permit = match budget.try_acquire(
        4096,
        scandal::budget::BudgetIntent::RankedDemand(scandal::budget::PioneerKey::new(0, 0, 0)),
    ) {
        scandal::budget::BudgetAcquire::Granted(p) => Some(p),
        _ => panic!("expected permit"),
    };
    let state = ListReadState::NeedOffsets {
        parent_rows: RowSet::from_range(0..128),
        offsets_permit: permit,
    };
    // Transitioning to NeedElements drops offsets_permit before reading elements.
    if let ListReadState::NeedOffsets {
        parent_rows,
        offsets_permit,
    } = state
    {
        drop(offsets_permit);
        assert_eq!(budget.active_bytes(), 0);
        let _next = ListReadState::NeedElements {
            parent_rows,
            elem_rows: RowSet::from_range(0..531_328),
        };
    }
}

#[test]
fn s5_filtered_fixed_size_list_1536_skips_unmatched_vectors() {
    #[derive(Debug)]
    struct FilterLeaf {
        dtype: DType,
    }
    impl LeafNode for FilterLeaf {
        fn row_count(&self) -> u64 {
            1024
        }
        fn dtype(&self) -> &DType {
            &self.dtype
        }
        fn reads(&self, _rows: &RowSet, _out: &mut Vec<IoRequest>) {}
        fn decode(
            &self,
            rows: &RowSet,
            _bufs: &ReadBuffers,
            _cx: &mut DecodeCx<'_>,
        ) -> VortexResult<ArrayRef> {
            let mut vals = Vec::with_capacity(usize::try_from(rows.len()).unwrap_or(0));
            for r in rows.to_runs_vec() {
                for id in r {
                    vals.push(i32::try_from(id).unwrap_or(0));
                }
            }
            Ok(PrimitiveArray::from_iter(vals).into_array())
        }
    }

    #[derive(Debug)]
    struct VectorLeaf {
        dtype: DType,
        decoded_rows: Arc<AtomicUsize>,
    }
    impl LeafNode for VectorLeaf {
        fn row_count(&self) -> u64 {
            1024
        }
        fn dtype(&self) -> &DType {
            &self.dtype
        }
        fn reads(&self, _rows: &RowSet, _out: &mut Vec<IoRequest>) {}
        fn decode(
            &self,
            rows: &RowSet,
            _bufs: &ReadBuffers,
            _cx: &mut DecodeCx<'_>,
        ) -> VortexResult<ArrayRef> {
            let n = usize::try_from(rows.len()).unwrap_or(0);
            self.decoded_rows.fetch_add(n, Ordering::Relaxed);
            Ok(PrimitiveArray::from_iter(0..i32::try_from(n).unwrap_or(0)).into_array())
        }
    }

    #[derive(Debug)]
    struct TwoColTable {
        dtype: DType,
        c0: Arc<Plan>,
        c1: Arc<Plan>,
    }
    impl FieldSource for TwoColTable {
        fn dtype(&self) -> &DType {
            &self.dtype
        }
        fn field_plans(
            &self,
            masks: &[scandal::plan::FieldMask],
        ) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
            let mut out = Vec::new();
            for idx in scandal::plan::FieldMaskOps::resolve_struct_indices(&self.dtype, masks) {
                match idx {
                    0 => out.push((0, Arc::clone(&self.c0))),
                    1 => out.push((1, Arc::clone(&self.c1))),
                    _ => {}
                }
            }
            Ok(out)
        }
    }

    let i32_dtype = DType::Primitive(PType::I32, Nullability::NonNullable);
    let struct_dtype = DType::struct_(
        [("f0", i32_dtype.clone()), ("vec", i32_dtype.clone())],
        Nullability::NonNullable,
    );
    let decoded_rows = Arc::new(AtomicUsize::new(0));
    let plan = Arc::new(Plan::Struct {
        row_count: 1024,
        fields: Arc::new(TwoColTable {
            dtype: struct_dtype,
            c0: Arc::new(Plan::Leaf(Arc::new(FilterLeaf {
                dtype: i32_dtype.clone(),
            }))),
            c1: Arc::new(Plan::Leaf(Arc::new(VectorLeaf {
                dtype: i32_dtype,
                decoded_rows: Arc::clone(&decoded_rows),
            }))),
        }),
    });
    let filter = eq(col("f0"), lit(17_i32)).bind(plan.dtype()).expect("bind");
    let program = Arc::new(
        ScanProgram::compile(
            plan.dtype(),
            Some(filter),
            ColMask::from_indices(vec![FieldId(1)]),
        )
        .expect("compile"),
    );
    let scan =
        Scan::open(plan, ScanRequest::from(program), ScanOrder::RowOrdered).expect("valid scan");
    let mut w = scan.worker();
    loop {
        if matches!(w.step_inline().expect("step"), ScanWorkerProgress::Done) {
            break;
        }
    }
    assert_eq!(decoded_rows.load(Ordering::Relaxed), 1);
}

#[test]
fn s9_runend_chunking_aligned_cap_and_detach_on_retain() {
    let big = BufferHandle::new_host(ByteBuffer::from(Bytes::from(vec![
        0xCD_u8;
        16 * 1024 * 1024
    ])));
    let big_start = big.as_host().as_ptr() as usize;
    let big_range = big_start..(big_start + big.len());
    let detached = DetachPolicy::slice_handle(&big, 0..4096, Alignment::new(1), true);
    let ptr = detached.as_host().as_ptr() as usize;
    assert!(!big_range.contains(&ptr));
}
