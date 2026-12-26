//! Real Parquet paths, using the same serial counters as tests/lists.rs.
#[allow(dead_code)]
mod common;
#[allow(dead_code)]
#[path="common/list_queries.rs"]
mod list_queries;
use std::sync::Arc;
use arrow_array::{Array,ArrayRef,Int32Array,ListArray,RecordBatch,StructArray,types::Int32Type};
use arrow_buffer::NullBuffer;
use arrow_schema::{Field,DataType};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use scandal::plan::{Emit,FieldPath,UnnestNullHandling,UnnestSpec};
use scandal_next::plan::Plan;
use scandal_next::scan::{Query,Wanted};
use scandal_next_parquet::open_apart;
use vortex_array::dtype::{Field as VField,Nullability::NonNullable};
use vortex_expr::{col,get_item,gt,lit,pack};
use vortex_session::VortexSession;

fn file(batch:RecordBatch,s:&VortexSession)->(Arc<Plan>,Bytes){
    let props=WriterProperties::builder().set_dictionary_enabled(false)
        .set_data_page_row_count_limit(64).set_write_batch_size(64).build();
    let mut writer=ArrowWriter::try_new(Vec::new(),batch.schema(),Some(props)).unwrap();
    writer.write(&batch).unwrap();
    let bytes=Bytes::from(writer.into_inner().unwrap());
    let p=common::resolve(&open_apart(0,bytes.len() as u64,s),&bytes,&mut common::Rng(5),s).unwrap();
    (p,bytes)
}

#[test]
fn unnest_path(){
    let s=scandal::session::new_scan_session();
    let l=ListArray::from_iter_primitive::<Int32Type,_,_>([Some(vec![Some(10),Some(11)]),Some(vec![]),Some(vec![Some(12)])]);
    let fields=vec![Arc::new(Field::new("l",l.data_type().clone(),true)),Arc::new(Field::new("other",DataType::Int32,false))];
    let st=StructArray::new(fields.into(),vec![Arc::new(l),Arc::new(Int32Array::from(vec![1,2,3]))],Some(NullBuffer::from(vec![false,true,true])));
    let batch=RecordBatch::try_from_iter([("s",Arc::new(st) as ArrayRef)]).unwrap();
    let (p,bytes)=file(batch,&s);
    let path=FieldPath::from(vec![VField::Name("s".into()),VField::Name("l".into())]);
    let row=UnnestSpec::virtual_row_dtype(p.dtype(),&path,UnnestNullHandling::Drop).unwrap();
    let emit=Emit::unnest(UnnestSpec::new(path,pack([("x",get_item("l",col("s")))],NonNullable).bind(&row).unwrap()));
    let q=Query{rows:None,filter:None,emit,ordered:true,wanted:Wanted::All};
    let (out,_)=list_queries::scan(&p,&bytes,&s,q,100);
    assert_eq!(out.len(),1);
    assert_eq!(out[0].as_primitive().as_::<i32>(),Some(12));
}

#[test]
fn parent_filter(){
    let s=scandal::session::new_scan_session();
    let l=ListArray::from_iter_primitive::<Int32Type,_,_>((0..4096).map(|i|Some((0..16).map(|j|Some(i*16+j)).collect::<Vec<_>>())));
    let id=Int32Array::from_iter_values(0..4096);
    let batch=RecordBatch::try_from_iter([("id",Arc::new(id) as ArrayRef),("l",Arc::new(l))]).unwrap();
    let (p,bytes)=file(batch,&s);
    for (cutoff,field,n) in [(-1,"l",4096),(4095,"l",0),(4094,"l",1),(4094,"id",1)] {
        let emit=Emit::Project(pack([("x",col(field))],NonNullable).bind(p.dtype()).unwrap());
        let filter=Some(gt(col("id"),lit(cutoff)).bind(p.dtype()).unwrap());
        let q=Query{rows:None,filter,emit,ordered:true,wanted:Wanted::All};
        let (out,work)=list_queries::scan(&p,&bytes,&s,q,u64::MAX);
        eprintln!("id > {cutoff}, {field}, {} rows {work:?}",out.len());
        assert_eq!(out.len(),n);
        if field=="l" && n==1 {assert_eq!(out[0].as_list().elements().unwrap()[0].as_primitive().as_::<i32>(),Some(65520));}
    }
}
