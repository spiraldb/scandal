use std::sync::Arc;

use arrow_array::{DictionaryArray, Int8Array, Int64Array, RecordBatch, StructArray};
use arrow_array::types::Int8Type;
use arrow_cast::cast;
use arrow_schema::DataType;
use arrow_ipc::writer::FileWriter;
use scandal::FieldOrdinal;
use scandal_next::fields::Path;
use scandal_next::lattice::{Bytes, Lattice, Query, Serial, Object};
use scandal_next::plan::Directory;
use scandal_next::scan::{Query as ScanQuery, Wanted};
use vortex_array::VortexSessionExecute;
use vortex_arrow::{ArrowSessionExt, ExecuteArrowExt};
use vortex_expr::{col, gt, lit};

#[test]
fn ipc_batches_with_a_filtered_limit() {
    run(Arc::new(Int64Array::from(vec![2,5,8])));
}

#[test]
fn dictionary_values_and_null_codes() {
    let keys = Int8Array::from(vec![None,Some(0),Some(1)]);
    let values = Arc::new(Int64Array::from(vec![5,8]));
    run(Arc::new(DictionaryArray::<Int8Type>::try_new(keys,values).unwrap()));
}

fn run(column: arrow_array::ArrayRef) {
    let mut bytes = vec![];
    let batch = RecordBatch::try_from_iter([("x",column)]).unwrap();
    let mut writer = FileWriter::try_new(&mut bytes, &batch.schema()).unwrap();
    for _ in 0..3 { writer.write(&batch).unwrap() }
    writer.finish().unwrap();
    drop(writer);
    let session = scandal::session::new_scan_session();
    let dtype = session.arrow().from_arrow_schema(&batch.schema()).unwrap();
    let scan = ScanQuery { filter: Some(gt(col("x"),lit(3i64)).bind(&dtype).unwrap()),
        emit: Path::project(&dtype, vec![FieldOrdinal(0).into()]).unwrap(), ordered: true, wanted: Wanted::First(3) };
    let file = scandal_next_arrow::open(0, bytes.len() as u64, session.clone()).unwrap();
    let plan = Arc::new(Directory::plan(dtype,vec![file]));
    let mut l = Lattice::new(&b"ipc"[..], plan, Query { scan, rows: None }, session.clone()).unwrap();
    l.sources = vec![Object { name: b"file".to_vec(), revision: b"1".to_vec() }];
    let serial = Serial { clock: &|| 0, pick: Some(&mut |n| n-1),
        fetch: &mut |name, s| { assert_eq!(name.object,b"file"); assert_eq!(name.revision,b"1"); Ok(Bytes(bytes[s.bytes.start as usize..s.bytes.end as usize].to_vec().into())) } };
    let result = serial.run(&l).unwrap();
    let mut out = vec![];
    let mut ctx = session.create_execution_ctx();
    for batch in result.batches {
        let batch = batch.unwrap();
        let array = batch.value.downcast_ref::<vortex_array::ArrayRef>().unwrap().clone().execute_arrow(None,&mut ctx).unwrap();
        let root = array.as_any().downcast_ref::<StructArray>().unwrap();
        out.extend_from_slice(cast(root.column(0),&DataType::Int64).unwrap().as_any().downcast_ref::<Int64Array>().unwrap().values());
    }
    assert_eq!(out, [5,8,5]);
    assert_eq!(result.counts.hits,0);
}
