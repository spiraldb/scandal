use super::*;
use std::sync::Mutex;
use std::task::Poll;
use scandal_next::counters;
use scandal_next::fields::Path;
use scandal_next::lattice::{Engine, Lattice, Object};
use scandal_next::scan::{Query, Wanted};
use scandal_next_core::{Bank, Config, Scan, Turned, Worker};
use scandal_next_core::seam::Read;

#[test]
fn staggered_pages_without_an_index() {
    const N: usize = 32 << 10;
    let batch = RecordBatch::try_from_iter([
        ("a", Arc::new(Int32Array::from_iter_values(0..4*N as i32)) as ArrayRef),
        ("b", Arc::new(Int64Array::from_iter_values(0..4*N as i64)) as ArrayRef),
    ]).unwrap();
    // Two pages of i32 and four of i64. Every other cut crosses an i32 page.
    let props = WriterProperties::builder()
        .set_data_page_size_limit(8*N)
        .set_data_page_row_count_limit(4*N)
        .set_write_batch_size(1024)
        .set_offset_index_disabled(true)
        .set_statistics_enabled(EnabledStatistics::None)
        .set_dictionary_enabled(false)
        .set_compression(Compression::SNAPPY)
        .build();
    let mut out = vec![];
    let mut writer = ArrowWriter::try_new(&mut out, batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let file = Bytes::from(out);
    let session = scandal::session::new_scan_session();
    let plan = common::load(&mut Rng(0),open,&file,&session).unwrap();
    let emit = Path::project(plan.dtype(),vec![FieldOrdinal(0).into(),FieldOrdinal(1).into()]).unwrap();
    let query = Query { rows:None, ordered:true, filter:None, emit, wanted:Wanted::All };
    let mut lattice = Lattice::new(b"units",plan,query,session.clone()).unwrap();
    lattice.sources.push(Object { name:vec![0], revision:vec![] });
    let bank = Arc::new(Mutex::new(Bank::new(12*N,16,move |reads:Vec<Read<Engine>>| {
        for read in reads {
            let span = &read.span().bytes;
            let data = file.slice(span.start as usize..span.end as usize);
            read.take(0).complete(Ok(scandal_next::lattice::Bytes(data.into())),0);
        }
    })));
    let scan = Scan::open(lattice,bank.clone(),Config { workers:1,..Config::default() });
    let mut worker = Worker::new(0);
    let mut parts = vec![];
    counters::start(|| 0);
    while !scan.ended() {
        match scan.next(0) {
            Poll::Ready(Some(b)) => parts.push(b.unwrap().value.downcast_ref::<vortex_array::ArrayRef>().unwrap().clone()),
            Poll::Ready(None) => break,
            Poll::Pending => assert!(matches!(scan.turn(&mut worker,&|| 0),Turned::Did)),
        }
    }
    let counts = counters::take();
    let want = expected(&batch,None,&[0,1],&session);
    assert_eq!(parts.iter().map(|a| a.len()).collect::<Vec<_>>(),[N;4]);
    assert!(same_rows(&concat(parts,&want,&session),&want));
    assert_eq!(counts.decodes,6);
    assert_eq!(bank.lock().unwrap().drawn(),0);
}
