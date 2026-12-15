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
    ColMask, DecodeCx, Field, FieldId, FieldMask, FieldMaskOps, FieldPath, FieldSource, LeafNode,
    Plan, ReadBuffers, RowSet,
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
    fn reads(&self, _: &RowSet, out: &mut Vec<IoRequest>) {
        if let Some(target) = self.1 {
            out.push(IoRequest::new(
                target,
                IoIntent::Fetch(FetchPriority::Normal),
            ));
        }
    }
    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        _: &mut DecodeCx<'_>,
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
        Ok(FieldMaskOps::resolve_struct_indices(&self.dtype, masks)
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
        let mut probe = RandomProbe::new(plan)
            .with_key_schema(KeySchema::composite(vec![FieldId(1), FieldId(0)], None));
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
            (ColMask::from_indices(vec![FieldId(1)]), 2),
            (ColMask::from_paths([path]), 1),
        ] {
            let mut probe = RandomProbe::open(
                plan.clone(),
                mask,
                Arc::new(IoScheduler::new(IoLimits::unlimited(), None)),
            );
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
        ColMask::from_paths([path]),
        Arc::new(IoScheduler::new(IoLimits::unlimited(), None)),
    );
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
        ColMask::from_indices(Vec::new()),
        io.clone(),
    );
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
        let mut probe =
            RandomProbe::new(plan).with_key_schema(KeySchema::sorted_primary(FieldId(0), order));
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
    for schema in [
        KeySchema::single(FieldId(0)),
        KeySchema::composite(vec![FieldId(0), FieldId(1)], None),
    ] {
        let mut probe = RandomProbe::new(leaf(PrimitiveArray::from_iter([7_i64]).into_array()))
            .with_key_schema(schema);
        probe.push_input(RandomProbeWave::from_composite_keys(vec![
            CompositeKey::new(vec![7_i64.into(), 99_i64.into()]),
        ]))?;
        assert!(probe.step_inline().is_err());
    }
    Ok(())
}

#[test]
fn blocked_lookup_cannot_resume_with_a_different_schema() -> VortexResult<()> {
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let object = io.register(ObjectSpec::new(
        ObjectIdentity::named("key"),
        1,
        None,
        Some(1),
    ));
    let target = ReadTarget::new(object, ByteRead::range(0, 1));
    let array = PrimitiveArray::from_iter([7_i64]).into_array();
    let plan = Arc::new(Plan::Leaf(Arc::new(Packed(array, Some(target)))));
    let mut probe = RandomProbe::open(plan, ColMask::all(), io.clone())
        .with_key_schema(KeySchema::single(FieldId(0)));
    probe.push_input(RandomProbeWave::from_scalar_keys([7_i64]))?;
    assert!(matches!(
        probe.step_inline()?,
        RandomProbeProgress::Blocked(_)
    ));
    let mut probe = probe.with_key_schema(KeySchema::composite(Vec::new(), None));
    assert_eq!(io.take_reads(1, &mut Vec::new()), 0);
    assert!(probe.step_inline().is_err());
    assert!(probe.step_inline().is_err());
    Ok(())
}

#[test]
fn each_wave_checks_key_types_even_after_a_mixed_width_hit() -> VortexResult<()> {
    let plan = leaf(PrimitiveArray::from_iter([7_i64]).into_array());
    let mut probe = RandomProbe::new(plan).with_key_schema(KeySchema::single(FieldId(0)));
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
    let mut probe = RandomProbe::new(leaf(input)).with_key_schema(KeySchema::composite(
        vec![FieldId(0), FieldId(1), FieldId(2)],
        None,
    ));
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
