mod runs;

use std::sync::Arc;

use vortex_array::arrays::VarBinViewArray;
use vortex_array::arrays::fixed_size_list::FixedSizeListArraySlotsExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{BoolArray, FixedSizeListArray, PrimitiveArray, StructArray};
use vortex_array::dtype::{DType, DecimalDType, FieldNames, Nullability};
use vortex_array::scalar::{DecimalValue, Scalar};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;

use crate::io::{
    ByteRead, FetchPriority, IoIntent, IoLimits, IoRequest, IoScheduler, ObjectIdentity,
    ObjectSpec, PhysicalReadResult, ReadTarget,
};
use crate::kernel::SortOrder;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::ByteBuffer;

use crate::plan::{
    ColumnSelection, DecodeContext, Field, FieldMask, FieldMaskExt, FieldOrdinal, FieldPath,
    FieldSource, LeafNode, Plan, ReadBuffers, RowSet,
};
use crate::probe::random::{
    CompositeKey, KeySchema, RandomProbe, RandomProbeProgress, RandomProbeWave,
};
use crate::scan::worker::WORKER_SESSION;

#[derive(Debug)]
struct Packed(ArrayRef, Option<ReadTarget>);

impl LeafNode for Packed {
    fn row_count(&self) -> u64 {
        self.0.len() as u64
    }
    fn dtype(&self) -> &DType {
        self.0.dtype()
    }
    fn reads(
        &self,
        _: &RowSet,
        _: &crate::plan::ReadBuffers,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<crate::plan::ReadDiscovery> {
        if let Some(target) = self.1 {
            out.push(IoRequest::new(
                target,
                IoIntent::Fetch(FetchPriority::Normal),
            ));
        }
        Ok(crate::plan::ReadDiscovery::Complete)
    }
    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        _: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        if let Some(target) = self.1 {
            assert!(bufs.get(&target).is_some());
        }
        let indices = PrimitiveArray::from_iter(rows.to_runs_vec().into_iter().flatten());
        self.0.clone().take(indices.into_array())
    }
}

fn leaf(array: ArrayRef) -> Arc<Plan> {
    Arc::new(Plan::Leaf(Arc::new(Packed(array, None))))
}

#[derive(Debug)]
struct Split {
    dtype: DType,
    children: [Arc<Plan>; 2],
    validity: Option<Arc<Plan>>,
}

impl FieldSource for Split {
    fn dtype(&self) -> &DType {
        &self.dtype
    }
    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        Ok(masks
            .resolve_struct_indices(&self.dtype)
            .into_iter()
            .map(|i| (i, self.children[i].clone()))
            .collect())
    }
    fn validity(&self) -> VortexResult<Option<Arc<Plan>>> {
        Ok(self.validity.clone())
    }
}

fn split(array: &ArrayRef, children: [Arc<Plan>; 2], valid: Option<[bool; 2]>) -> Arc<Plan> {
    let fields = Split {
        dtype: array.dtype().clone(),
        children,
        validity: valid.map(|bits| leaf(BoolArray::from_iter(bits).into_array())),
    };
    Arc::new(Plan::Struct {
        fields: Arc::new(fields),
        row_count: 2,
    })
}

fn layouts(second: ArrayRef, valid: Option<[bool; 2]>) -> VortexResult<Vec<Arc<Plan>>> {
    let id = PrimitiveArray::from_iter([10_i64, 20]).into_array();
    let root = StructArray::try_new(
        FieldNames::from(["id", "meta"]),
        vec![id.clone(), second.clone()],
        2,
        valid.map_or(Validity::NonNullable, Validity::from_iter),
    )?
    .into_array();
    let mut plans = Vec::new();
    if second.dtype().is_struct() {
        let st = second
            .clone()
            .execute::<StructArray>(&mut ExecutionCtx::new(WORKER_SESSION.clone()))?;
        let children = [0, 1].map(|i| leaf(st.unmasked_field(i).clone()));
        plans.push(split(
            &root,
            [leaf(id.clone()), split(&second, children, None)],
            valid,
        ));
    }
    plans.push(split(&root, [leaf(id), leaf(second)], valid));
    plans.push(leaf(root));
    Ok(plans)
}

#[test]
fn composite_keys_respect_parent_validity_and_schema_order() -> VortexResult<()> {
    let second = PrimitiveArray::from_iter([1_i64, 2]).into_array();
    for plan in layouts(second, Some([false, true]))? {
        let mut probe = RandomProbe::builder_default(plan)
            .with_key_schema(KeySchema::composite(
                vec![FieldOrdinal(1), FieldOrdinal(0)],
                None,
            ))
            .start()?;
        let key = |a: i64, b: i64| CompositeKey::new(vec![a.into(), b.into()]);
        probe.push_input(RandomProbeWave::from_composite_keys(vec![
            key(1, 10),
            key(2, 20),
            key(20, 2),
        ]))?;
        let RandomProbeProgress::Batch(batch) = probe.step_inline()? else {
            panic!("expected key batch")
        };
        assert_eq!(batch.request_indices, [1]);
        assert!(!batch.found.value(0));
        assert!(batch.found.value(1));
        assert!(!batch.found.value(2));
    }
    Ok(())
}

#[test]
fn packed_and_split_projections_agree_on_duplicate_rows_and_misses() -> VortexResult<()> {
    let x = PrimitiveArray::from_iter([11_i64, 22]).into_array();
    let y = PrimitiveArray::from_iter([33_i64, 44]).into_array();
    let meta = StructArray::try_new(
        FieldNames::from(["x", "y"]),
        vec![x, y],
        2,
        Validity::NonNullable,
    )?
    .into_array();
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    for plan in layouts(meta, None)? {
        let path = FieldPath::from_name("meta").push(Field::Name("x".into()));
        for (mask, width) in [
            (ColumnSelection::from_indices(vec![FieldOrdinal(1)]), 2),
            (ColumnSelection::from_paths([path]), 1),
        ] {
            let mut probe = RandomProbe::open(
                plan.clone(),
                mask,
                Arc::new(IoScheduler::new(IoLimits::unlimited(), None)),
            )?;
            probe.push_input(RandomProbeWave::from_global_row_ids([1, 99, 0, 1]))?;
            probe.push_input(RandomProbeWave::from_global_row_ids([99]))?;
            let RandomProbeProgress::Batch(hit) = probe.step_inline()? else {
                panic!("expected rows")
            };
            assert_eq!(hit.request_indices, [0, 2, 3]);
            let RandomProbeProgress::Batch(miss) = probe.step_inline()? else {
                panic!("expected empty batch")
            };
            assert!(miss.request_indices.is_empty());
            assert_eq!(miss.wave_len, 1);
            assert!(!miss.found.value(0));
            assert!(matches!(
                probe.step_inline()?,
                RandomProbeProgress::NeedInput
            ));
            probe.push_input(RandomProbeWave::from_global_row_ids([]))?;
            probe.finish_input();
            let RandomProbeProgress::Batch(empty) = probe.step_inline()? else {
                panic!("an empty wave must still produce a batch")
            };
            assert_eq!(empty.wave_len, 0);
            assert_eq!(empty.found.len(), 0);
            assert!(empty.request_indices.is_empty());
            assert_eq!(empty.batch.len(), 0);
            assert_eq!(empty.batch.dtype(), hit.batch.dtype());
            assert!(matches!(probe.step_inline()?, RandomProbeProgress::Done));
            assert_eq!(miss.batch.len(), 0);
            assert_eq!(miss.batch.dtype(), hit.batch.dtype());
            let root = hit.batch.execute::<StructArray>(&mut ctx)?;
            let meta = root
                .unmasked_field(0)
                .clone()
                .execute::<StructArray>(&mut ctx)?;
            assert_eq!(
                meta.dtype()
                    .as_struct_fields_opt()
                    .expect("struct")
                    .nfields(),
                width
            );
            let x = meta
                .unmasked_field(0)
                .clone()
                .execute::<PrimitiveArray>(&mut ctx)?;
            assert_eq!(x.as_slice::<i64>(), &[22, 11, 22]);
            if width == 2 {
                let y = meta
                    .unmasked_field(1)
                    .clone()
                    .execute::<PrimitiveArray>(&mut ctx)?;
                assert_eq!(y.as_slice::<i64>(), &[44, 33, 44]);
            }
        }
    }
    Ok(())
}

#[test]
fn packed_fixed_list_projects_elements_on_hits_and_misses() -> VortexResult<()> {
    let elements = StructArray::try_new(
        FieldNames::from(["x", "y"]),
        vec![
            PrimitiveArray::from_iter([11_i64, 12, 21, 22]).into_array(),
            PrimitiveArray::from_iter([1_i64, 2, 3, 4]).into_array(),
        ],
        4,
        Validity::NonNullable,
    )?
    .into_array();
    let fixed = FixedSizeListArray::try_new(elements, 2, Validity::NonNullable, 2)?.into_array();
    let path = FieldPath::root()
        .push(Field::ElementType)
        .push(Field::Name("x".into()));
    let mut probe = RandomProbe::open(
        leaf(fixed),
        ColumnSelection::from_paths([path]),
        Arc::new(IoScheduler::new(IoLimits::unlimited(), None)),
    )?;
    probe.push_input(RandomProbeWave::from_global_row_ids([1, 99, 0, 1]))?;
    probe.push_input(RandomProbeWave::from_global_row_ids([99]))?;
    let RandomProbeProgress::Batch(hit) = probe.step_inline()? else {
        panic!("expected rows")
    };
    let RandomProbeProgress::Batch(miss) = probe.step_inline()? else {
        panic!("expected empty batch")
    };
    assert_eq!(hit.request_indices, [0, 2, 3]);
    assert_eq!(miss.batch.len(), 0);
    assert_eq!(miss.batch.dtype(), hit.batch.dtype());
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    let list = hit.batch.execute::<FixedSizeListArray>(&mut ctx)?;
    let st = list.elements().clone().execute::<StructArray>(&mut ctx)?;
    assert_eq!(
        st.dtype().as_struct_fields_opt().expect("struct").nfields(),
        1
    );
    let x = st
        .unmasked_field_by_name("x")?
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(x.as_slice::<i64>(), &[21, 22, 11, 12, 21, 22]);
    Ok(())
}

#[test]
fn empty_projection_still_fetches_packed_parent_validity() -> VortexResult<()> {
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let object = io.register(ObjectSpec::new(
        ObjectIdentity::named("validity"),
        1,
        None,
        Some(1),
    ));
    let target = ReadTarget::new(object, ByteRead::range(0, 1));
    let packed = StructArray::try_new(
        FieldNames::from(["id"]),
        vec![PrimitiveArray::from_iter([1_i64, 2]).into_array()],
        2,
        Validity::from_iter([false, true]),
    )?
    .into_array();
    let mut probe = RandomProbe::open(
        Arc::new(Plan::Leaf(Arc::new(Packed(packed, Some(target))))),
        ColumnSelection::from_indices(Vec::new()),
        io.clone(),
    )?;
    probe.push_input(RandomProbeWave::from_global_row_ids([1, 0]))?;
    probe.push_input(RandomProbeWave::from_global_row_ids([3]))?;
    assert!(matches!(
        probe.step_inline()?,
        RandomProbeProgress::Blocked(_)
    ));
    let mut reads = Vec::new();
    assert_eq!(io.take_reads(1, &mut reads), 1);
    io.complete(
        reads[0].id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::full(1, 1)),
            None,
        )),
    );
    let RandomProbeProgress::Batch(hit) = probe.step_inline()? else {
        panic!("expected rows")
    };
    let RandomProbeProgress::Batch(miss) = probe.step_inline()? else {
        panic!("expected empty batch")
    };
    assert_eq!(hit.batch.dtype(), miss.batch.dtype());
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    let st = hit.batch.execute::<StructArray>(&mut ctx)?;
    assert_eq!(st.iter_unmasked_fields().count(), 0);
    let valid = st.struct_validity().execute_mask(st.len(), &mut ctx)?;
    assert!(valid.value(0));
    assert!(!valid.value(1));
    Ok(())
}

#[test]
fn physical_narrowing_cannot_change_nan_or_zero_equality() -> VortexResult<()> {
    for (order, expected) in [
        (SortOrder::ascending_sql(), vec![0]),
        (SortOrder::ascending_total(), vec![0, 1]),
    ] {
        let plan = leaf(PrimitiveArray::from_iter([-0.0_f64, f64::NAN]).into_array());
        let mut probe = RandomProbe::builder_default(plan)
            .with_key_schema(KeySchema::sorted_primary(FieldOrdinal(0), order))
            .start()?;
        probe.push_input(RandomProbeWave::from_scalar_keys([
            0.0_f64,
            f64::from_bits(f64::NAN.to_bits() + 1),
        ]))?;
        let RandomProbeProgress::Batch(hit) = probe.step_inline()? else {
            panic!("expected matches")
        };
        assert_eq!(hit.request_indices, expected);
    }
    Ok(())
}

#[test]
fn scalar_key_does_not_match_a_composite_prefix() -> VortexResult<()> {
    let plan = leaf(PrimitiveArray::from_iter([7_i64]).into_array());
    assert!(
        RandomProbe::builder_default(Arc::clone(&plan))
            .with_key_schema(KeySchema::composite(
                vec![FieldOrdinal(0), FieldOrdinal(1)],
                None
            ))
            .start()
            .is_err()
    );
    let mut probe = RandomProbe::builder_default(plan)
        .with_key_schema(KeySchema::single(FieldOrdinal(0)))
        .start()?;
    probe.push_input(RandomProbeWave::from_composite_keys(vec![
        CompositeKey::new(vec![7_i64.into(), 99_i64.into()]),
    ]))?;
    assert!(probe.step_inline().is_err());
    Ok(())
}

#[test]
fn each_wave_checks_key_types_even_after_a_mixed_width_hit() -> VortexResult<()> {
    let plan = leaf(PrimitiveArray::from_iter([7_i64]).into_array());
    let mut probe = RandomProbe::builder_default(plan)
        .with_key_schema(KeySchema::single(FieldOrdinal(0)))
        .start()?;
    probe.push_input(RandomProbeWave::from_scalar_keys([
        Scalar::from(7_i32),
        Scalar::null(DType::Null),
    ]))?;
    let RandomProbeProgress::Batch(hit) = probe.step_inline()? else {
        panic!("expected a mixed-width hit")
    };
    assert_eq!(hit.request_indices, [0]);
    let decimal = Scalar::decimal(
        DecimalValue::I64(7),
        DecimalDType::new(18, 0),
        Nullability::NonNullable,
    );
    for key in [Scalar::from(7_u64), decimal] {
        probe.push_input(RandomProbeWave::from_scalar_keys([key]))?;
        assert!(probe.step_inline().is_err());
    }
    probe.push_input(RandomProbeWave::from_scalar_keys([7_i64]))?;
    let RandomProbeProgress::Batch(retry) = probe.step_inline()? else {
        panic!("invalid input must not poison the next wave")
    };
    assert_eq!(retry.request_indices, [0]);
    Ok(())
}

#[test]
fn repeated_composite_keys_scatter_nullable_strings_and_mixed_widths() -> VortexResult<()> {
    let long = "non-inline string";
    let input = StructArray::try_new(
        FieldNames::from(["prefix", "name", "flag"]),
        vec![
            PrimitiveArray::from_iter([1_i16; 5]).into_array(),
            VarBinViewArray::from_iter_nullable_str([
                Some("a"),
                Some(long),
                None,
                Some("a"),
                Some(long),
            ])
            .into_array(),
            BoolArray::from_iter([true, true, true, false, true]).into_array(),
        ],
        5,
        Validity::NonNullable,
    )?
    .into_array();
    let mut probe = RandomProbe::builder_default(leaf(input))
        .with_key_schema(KeySchema::composite(
            vec![FieldOrdinal(0), FieldOrdinal(1), FieldOrdinal(2)],
            None,
        ))
        .start()?;
    let key = |name: &'static str, flag: bool| {
        CompositeKey::new(vec![
            1_i64.into(),
            Scalar::utf8(name, Nullability::NonNullable),
            flag.into(),
        ])
    };
    probe.push_input(RandomProbeWave::from_composite_keys(vec![
        key(long, true),
        key("a", false),
        key(long, true),
        key("absent", true),
    ]))?;
    let RandomProbeProgress::Batch(batch) = probe.step_inline()? else {
        panic!("missing composite key batch")
    };
    assert_eq!(batch.request_indices, [0, 0, 1, 2, 2]);
    assert!(!batch.found.value(3));
    Ok(())
}

#[test]
fn revisit_without_missing_inputs_fails_and_multicol_revisit_does_not_duplicate_ordinary_io()
-> VortexResult<()> {
    // 1. A leaf returning ReadDiscovery::Revisit with no missing inputs must fail cleanly
    //    rather than looping forever in Probe's ListResolution::resolve.
    #[derive(Debug)]
    struct StuckRevisitLeaf {
        dtype: DType,
    }
    impl LeafNode for StuckRevisitLeaf {
        fn row_count(&self) -> u64 {
            2
        }
        fn dtype(&self) -> &DType {
            &self.dtype
        }
        fn reads(
            &self,
            _: &RowSet,
            _: &ReadBuffers,
            _: &mut Vec<IoRequest>,
        ) -> VortexResult<crate::plan::ReadDiscovery> {
            Ok(crate::plan::ReadDiscovery::Revisit)
        }
        fn decode(
            &self,
            _: &RowSet,
            _: &ReadBuffers,
            _: &mut DecodeContext<'_>,
        ) -> VortexResult<ArrayRef> {
            unreachable!("decode must not run when revisit makes no progress")
        }
    }

    let stuck_plan = Arc::new(Plan::Leaf(Arc::new(StuckRevisitLeaf {
        dtype: DType::Primitive(vortex_array::dtype::PType::I64, Nullability::NonNullable),
    })));
    let mut stuck_probe = RandomProbe::open(
        stuck_plan,
        ColumnSelection::all(),
        Arc::new(IoScheduler::new(IoLimits::unlimited(), None)),
    )?;
    stuck_probe.push_input(RandomProbeWave::from_global_row_ids([0, 1]))?;
    stuck_probe.finish_input();
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    let mut stuck_err = None;
    for _ in 0..16 {
        match stuck_probe.step(&mut ctx) {
            Ok(RandomProbeProgress::Yield) => continue,
            Ok(other) => panic!("expected progress-guard error before {other:?}"),
            Err(e) => {
                stuck_err = Some(e);
                break;
            }
        }
    }
    assert!(
        stuck_err
            .expect("stuck revisit must return Err")
            .to_string()
            .contains("revisit without missing inputs")
    );

    // 2. Multi-column revisit: col 0 is ordinary (Complete, target 0..8) and col 1 revisits
    //    (pass 1: target 8..16 + Revisit; pass 2: target 16..24 + Complete). Completing col 1's
    //    pass-1 read while col 0 is still in-flight must NOT re-submit col 0's read.
    #[derive(Debug)]
    struct TwoPassRevisitLeaf {
        values: ArrayRef,
        first: ReadTarget,
        second: ReadTarget,
    }
    impl LeafNode for TwoPassRevisitLeaf {
        fn row_count(&self) -> u64 {
            self.values.len() as u64
        }
        fn dtype(&self) -> &DType {
            self.values.dtype()
        }
        fn reads(
            &self,
            _: &RowSet,
            buffers: &ReadBuffers,
            out: &mut Vec<IoRequest>,
        ) -> VortexResult<crate::plan::ReadDiscovery> {
            if buffers.get(&self.first).is_none() {
                out.push(IoRequest::new(
                    self.first,
                    IoIntent::Fetch(FetchPriority::Normal),
                ));
                return Ok(crate::plan::ReadDiscovery::Revisit);
            }
            out.push(IoRequest::new(
                self.first,
                IoIntent::Fetch(FetchPriority::Normal),
            ));
            out.push(IoRequest::new(
                self.second,
                IoIntent::Fetch(FetchPriority::Normal),
            ));
            Ok(crate::plan::ReadDiscovery::Complete)
        }
        fn decode(
            &self,
            rows: &RowSet,
            bufs: &ReadBuffers,
            _: &mut DecodeContext<'_>,
        ) -> VortexResult<ArrayRef> {
            assert!(bufs.get(&self.first).is_some());
            assert!(bufs.get(&self.second).is_some());
            let indices = PrimitiveArray::from_iter(rows.to_runs_vec().into_iter().flatten());
            self.values.clone().take(indices.into_array())
        }
    }

    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let obj = scheduler.register(ObjectSpec::new(
        ObjectIdentity::unique("probe-revisit-no-dup"),
        16,
        None,
        Some(64),
    ));
    let t_ordinary = ReadTarget::new(obj, ByteRead::range(0, 8));
    let t_revisit_1 = ReadTarget::new(obj, ByteRead::range(8, 8));
    let t_revisit_2 = ReadTarget::new(obj, ByteRead::range(16, 8));

    let col0 = PrimitiveArray::from_iter([10_i64, 20]).into_array();
    let col1 = PrimitiveArray::from_iter([100_i64, 200]).into_array();
    let root_dtype = DType::Struct(
        vortex_array::dtype::StructFields::new(
            FieldNames::from(["a", "b"]),
            vec![col0.dtype().clone(), col1.dtype().clone()],
        ),
        Nullability::NonNullable,
    );
    let plan = Arc::new(Plan::Struct {
        row_count: 2,
        fields: Arc::new(Split {
            dtype: root_dtype,
            children: [
                Arc::new(Plan::Leaf(Arc::new(Packed(col0, Some(t_ordinary))))),
                Arc::new(Plan::Leaf(Arc::new(TwoPassRevisitLeaf {
                    values: col1,
                    first: t_revisit_1,
                    second: t_revisit_2,
                }))),
            ],
            validity: None,
        }),
    });

    let mut probe = RandomProbe::open(plan, ColumnSelection::all(), Arc::clone(&scheduler))?;
    probe.push_input(RandomProbeWave::from_global_row_ids([1, 0]))?;
    probe.finish_input();

    // Hold back col 0's read while completing col 1's pass-1 read to force `ListResolution::resolve`
    // to run while col 0 is still in-flight!
    let mut held_ordinary = None;
    let mut ordinary_submissions = 0usize;
    let mut got = None;
    for _ in 0..32 {
        match probe.step(&mut ctx)? {
            RandomProbeProgress::Batch(batch) => got = Some(batch),
            RandomProbeProgress::Done => break,
            RandomProbeProgress::Yield | RandomProbeProgress::Blocked(_) => {
                let mut issued_any = false;
                for (read, ack) in scheduler.issue_reads(None, 16) {
                    issued_any = true;
                    let target = ReadTarget::new(read.object, read.read);
                    if target == t_ordinary {
                        ordinary_submissions += 1;
                        held_ordinary = Some(ack);
                    } else {
                        ack.complete(Ok(PhysicalReadResult::new(
                            BufferHandle::new_host(ByteBuffer::from(vec![0u8; 8])),
                            Some(64),
                        )));
                    }
                }
                // Once col 1's second read has been issued/completed and nothing else is ready,
                // release the held ordinary col 0 read.
                if !issued_any && let Some(ack) = held_ordinary.take() {
                    ack.complete(Ok(PhysicalReadResult::new(
                        BufferHandle::new_host(ByteBuffer::from(vec![0u8; 8])),
                        Some(64),
                    )));
                }
            }
            RandomProbeProgress::NeedInput => {}
        }
    }
    assert_eq!(
        ordinary_submissions, 1,
        "revisiting col 1 while col 0 is in-flight must not duplicate col 0's read"
    );
    let batch = got.expect("expected output batch");
    let st = batch.batch.execute::<StructArray>(&mut ctx)?;
    let a = st
        .unmasked_field(0)
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;
    let b = st
        .unmasked_field(1)
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(a.as_slice::<i64>(), &[20, 10]);
    assert_eq!(b.as_slice::<i64>(), &[200, 100]);
    Ok(())
}
