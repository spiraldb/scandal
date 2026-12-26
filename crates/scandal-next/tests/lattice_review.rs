//! Review of 104a3a49. Synthetic plans only, with the serial core.
use std::sync::{Arc, LazyLock};
use scandal::FieldOrdinal;
use scandal_next::fields::Path;
use scandal_next::lattice::{Lattice, Serial};
use scandal_next::plan::{Cell, Children, ColumnPlan, Plan};
use scandal_next::scan::{Query, Wanted};
use vortex_array::arrays::{BoolArray, PrimitiveArray};
use vortex_array::dtype::{DType, Nullability, StructFields};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;

static SESSION: LazyLock<vortex_session::VortexSession> = LazyLock::new(scandal::session::new_scan_session);

fn schema(names: &[&'static str], cols: &[Arc<ColumnPlan>], nulls: Nullability) -> DType {
    DType::Struct(StructFields::new(names.iter().copied().collect(),
        cols.iter().map(|p| p.dtype().clone()).collect()), nulls)
}

fn group(names: &[&'static str], cols: Vec<Arc<ColumnPlan>>) -> Arc<Plan> {
    let dtype = schema(names, &cols, Nullability::NonNullable);
    Arc::new(Plan::group(cols[0].rows(), dtype, Children::resident(cols)).unwrap())
}

fn nested(x: Arc<ColumnPlan>, valid: Vec<bool>) -> Arc<ColumnPlan> {
    let dtype = schema(&["x"], std::slice::from_ref(&x), Nullability::Nullable);
    let bits = ColumnPlan::resident(BoolArray::from_iter(valid).into_array());
    Arc::new(ColumnPlan::structure(x.rows(), dtype, Children::resident(vec![x]), Some(bits)).unwrap())
}

#[test]
fn project_whole_nullable_struct() {
    let x = ColumnPlan::resident(PrimitiveArray::from_iter([3i64, 9]).into_array());
    let p = group(&["s"], vec![nested(x, vec![true, false])]);
    let emit = Path::project(p.dtype(), vec![FieldOrdinal(0).into()]).unwrap();
    let q = Query { rows: None, filter: None, emit, ordered: true, wanted: Wanted::All };
    let l = Lattice::new(b"s", p, q, SESSION.clone()).unwrap();
    let out = Serial { fetch: &mut |_,_| unreachable!(), clock: &|| 0, pick: None }.run(&l).unwrap();
    let batch = out.batches[0].as_ref().unwrap();
    let mut ctx = ExecutionCtx::new(SESSION.clone());
    let a = batch.value.downcast_ref::<ArrayRef>().unwrap().clone().execute::<StructArray>(&mut ctx).unwrap();
    let s = a.unmasked_field(0);
    assert!(!s.execute_scalar(0, &mut ctx).unwrap().is_null());
    assert!(s.execute_scalar(1, &mut ctx).unwrap().is_null());
}

#[test]
#[ignore = "known failure on 104a3a49"]
fn dictionary_with_packed_values() {
    let values = ColumnPlan::resident(PrimitiveArray::from_iter([3i64, 9]).into_array());
    let packed = ColumnPlan::packed(2, values.dtype().clone(), Cell::ready(values));
    let codes = ColumnPlan::resident(PrimitiveArray::from_iter([1u32, 0]).into_array());
    let p = group(&["d"], vec![Arc::new(ColumnPlan::dict(codes, Arc::new(packed)).unwrap())]);
    let emit = Path::project(p.dtype(), vec![FieldOrdinal(0).into()]).unwrap();
    let q = Query { rows: None, filter: None, emit, ordered: true, wanted: Wanted::All };
    let l = Lattice::new(b"d", p, q, SESSION.clone()).unwrap();
    let out = Serial { fetch: &mut |_,_| unreachable!(), clock: &|| 0, pick: None }.run(&l).unwrap();
    let batch = out.batches[0].as_ref().unwrap();
    let mut ctx = ExecutionCtx::new(SESSION.clone());
    let a = batch.value.downcast_ref::<ArrayRef>().unwrap().clone().execute::<StructArray>(&mut ctx).unwrap();
    assert_eq!(a.unmasked_field(0).execute_scalar(0, &mut ctx).unwrap().as_primitive().as_::<i64>(), Some(9));
}
