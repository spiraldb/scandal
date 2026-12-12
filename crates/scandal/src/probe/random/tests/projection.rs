use std::sync::Arc;

use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{BoolArray, PrimitiveArray, StructArray};
use vortex_array::dtype::{DType, FieldNames};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;

use crate::io::{IoLimits, IoRequest, IoScheduler};
use crate::plan::{
    ColMask, EvalCx, Field, FieldId, FieldMask, FieldMaskOps, FieldPath, FieldTable, LeafNode,
    Plan, ReadBuffers, RowSet,
};
use crate::probe::random::{CompositeKey, KeySchema, PointProbeProgress, Probe, ProbeWave};
use crate::scan::worker::WORKER_SESSION;

#[derive(Debug)]
struct Packed(ArrayRef);

impl LeafNode for Packed {
    fn row_count(&self) -> u64 {
        self.0.len() as u64
    }
    fn dtype(&self) -> &DType {
        self.0.dtype()
    }
    fn reads(&self, _: &RowSet, _: &mut Vec<IoRequest>) {}
    fn decode(&self, rows: &RowSet, _: &ReadBuffers, _: &mut EvalCx<'_>) -> VortexResult<ArrayRef> {
        let indices = PrimitiveArray::from_iter(rows.to_runs_vec().into_iter().flatten());
        self.0.clone().take(indices.into_array())
    }
}

fn leaf(array: ArrayRef) -> Arc<Plan> {
    Arc::new(Plan::Leaf(Arc::new(Packed(array))))
}

#[derive(Debug)]
struct Split {
    dtype: DType,
    children: [Arc<Plan>; 2],
    validity: Option<Arc<Plan>>,
}

impl FieldTable for Split {
    fn dtype(&self) -> &DType {
        &self.dtype
    }
    fn fields(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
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
        let mut probe = Probe::new(plan)
            .with_key_schema(KeySchema::composite(vec![FieldId(1), FieldId(0)], None));
        let key = |a: i64, b: i64| CompositeKey::new(vec![a.into(), b.into()]);
        probe.push_wave(ProbeWave::from_composite_keys(vec![
            key(1, 10),
            key(2, 20),
            key(20, 2),
        ]))?;
        let PointProbeProgress::Batch(batch) = probe.step()? else {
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
            let mut probe = Probe::open(
                plan.clone(),
                mask,
                Arc::new(IoScheduler::new(IoLimits::unlimited(), None)),
            );
            probe.push_wave(ProbeWave::from_global_row_ids([1, 99, 0, 1]))?;
            probe.push_wave(ProbeWave::from_global_row_ids([99]))?;
            let PointProbeProgress::Batch(hit) = probe.step()? else {
                panic!("expected rows")
            };
            assert_eq!(hit.request_indices, [0, 2, 3]);
            let PointProbeProgress::Batch(miss) = probe.step()? else {
                panic!("expected empty batch")
            };
            assert!(miss.request_indices.is_empty());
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
