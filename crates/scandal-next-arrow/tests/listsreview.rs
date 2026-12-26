//! Arrow IPC with a list and an unrelated projected column.
use std::sync::Arc;
use arrow_array::{ArrayRef,Int32Array,ListArray,RecordBatch,types::Int32Type};
use arrow_ipc::writer::FileWriter;
use scandal::FieldOrdinal;
use scandal_next::fields::Path;
use scandal_next::lattice::{Bytes,Lattice,Object,Serial};
use scandal_next::plan::{Directory,Plan};
use scandal_next::scan::{Query,Wanted};
use vortex_arrow::ArrowSessionExt;

#[test]
fn ipc_list(){
    let l=ListArray::from_iter_primitive::<Int32Type,_,_>([Some(vec![Some(1)]),Some(vec![]),None]);
    let b=RecordBatch::try_from_iter([("id",Arc::new(Int32Array::from(vec![10,11,12])) as ArrayRef),("l",Arc::new(l))]).unwrap();
    let mut w=FileWriter::try_new(Vec::new(),&b.schema()).unwrap();
    w.write(&b).unwrap();
    let bytes=w.into_inner().unwrap();
    let session=scandal::session::new_scan_session();
    let dt=session.arrow().from_arrow_schema(&b.schema()).unwrap();
    let q=Query{rows:None,filter:None,emit:Path::project(&dt,vec![FieldOrdinal(0).into()]).unwrap(),ordered:true,wanted:Wanted::All};
    let file=scandal_next_arrow::open(0,bytes.len() as u64,session.clone()).unwrap();
    let p:Arc<Plan>=Arc::new(Directory::plan(dt,vec![file]));
    let mut l=Lattice::new(b"lists",p,q,session).unwrap();
    l.sources.push(Object{name:b"ipc".to_vec(),revision:vec![]});
    let out=Serial{clock:&||0,pick:None,fetch:&mut |_,s|
        Ok(Bytes(bytes[s.bytes.start as usize..s.bytes.end as usize].to_vec().into()))
    }.run(&l).unwrap();
    assert_eq!(out.batches.into_iter().map(|v|v.unwrap().rows.as_set().len()).sum::<u64>(),3);
}
