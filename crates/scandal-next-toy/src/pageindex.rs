#[path = "../../scandal-next-core/tests/driver/mod.rs"]
mod driver;

use std::sync::Mutex;

use scandal::kernel::RowSet;
use scandal_next::lattice::{Bytes, Engine, Lattice, Object, Serial};
use scandal_next_core::{Config as Workers, Estimate, Link, Scan as Threaded};
use scandal_next_core::seam::{Name, Span as ReadSpan};

use super::*;

#[test]
fn selective_reads() -> VortexResult<()> {
    let mut missed = vec![];
    for predicate in [false, true] {
        let mut input = rows();
        for (i, row) in input.iter_mut().enumerate() {
            let padding = if !predicate { 31999 } else if i % 37 % 11 == 0 { 0 } else { 32000 };
            row.1 = Some(format!("{i:03}{}", "x".repeat(padding)));
        }
        let [data, _] = write(&input, true, &[]);
        let end = data.len()-8;
        let len = u64::from_le_bytes(data[end..].try_into().unwrap()) as usize;
        let footer: Footer = serde_json::from_slice(&data[end-len..end]).unwrap();
        let chunk = &footer.groups[1][1];
        let index = chunk.index.unwrap();
        let table: Index = serde_json::from_slice(&data[index.offset as usize..][..index.len as usize]).unwrap();
        let page = table.pages[0].data;
        let make = || -> VortexResult<_> {
            let (field, filter) = if predicate {
                (0, compare_with_mode(CompareOperator::Lt, CompareMode::TOTAL_ORDER, col("label"), lit("043")))
            } else {
                (1, compare_with_mode(CompareOperator::Eq, CompareMode::TOTAL_ORDER, col("id"), lit(-9i64)))
            };
            let query = Query { rows: None, filter: Some(filter.bind(&schema())?), emit: project(&[field])?,
                ordered: true, wanted: Wanted::All };
            let mut l = Lattice::new(b"toy", Arc::new(file(data.len() as u64)?), query, VortexSession::empty())?;
            l.sources.push(Object { name: b"file".to_vec(), revision: vec![0] });
            Ok(l)
        };
        for (workers, link) in [
            (0, Estimate::default()), (2, Estimate::default()),
            (2, Estimate { bytes_per_s: 1_000_000_000, latency_ns: 50_000 }),
            (2, Estimate { bytes_per_s: 100_000_000, latency_ns: 30_000_000 }),
        ] {
            let l = make()?;
            let reads = Mutex::new(vec![]);
            let mut fetch = |_: Name<'_>, s: &ReadSpan| {
                reads.lock().unwrap().push(s.bytes.clone());
                Ok(Bytes(ByteBuffer::copy_from(&data[s.bytes.start as usize..s.bytes.end as usize])))
            };
            let batches = if workers == 0 {
                Serial::<Engine> { fetch: &mut fetch, pick: None, clock: &|| 0 }.run(&l).unwrap().batches
            } else {
                driver::drive(workers, true, usize::MAX, 128, |bank| Threaded::open(&l, bank,
                    Workers { workers, link: Arc::new(Link::new(link)), ..Workers::default() }), fetch).0
            };
            let mut ctx = ExecutionCtx::new(VortexSession::empty());
            let mut actual = vec![];
            for batch in batches {
                let batch = batch.unwrap();
                let array = batch.value.downcast_ref::<ArrayRef>().unwrap().clone().execute::<StructArray>(&mut ctx)?;
                let field = array.unmasked_field(0);
                for i in 0..array.len() { actual.push(field.execute_scalar(i, &mut ctx)?); }
            }
            if predicate {
                assert_eq!(actual.iter().map(number).collect::<Vec<_>>(), input[..43].iter().map(|r| r.0).collect::<Vec<_>>());
            } else {
                assert_eq!(actual.len(), 1);
                assert_eq!(text(&actual[0]), input[43].1);
            }
            let reads = reads.into_inner().unwrap();
            let fetched = RowSet::from_ranges(reads.clone());
            let bytes = |b: Block| fetched.intersect(&RowSet::from_range(b.offset..b.offset + u64::from(b.len))).len();
            eprintln!("predicate={predicate} workers={workers} {link:?} index={}/{} data={}/{} first={} {reads:?}",
                bytes(index), index.len, bytes(chunk.stream), chunk.stream.len, page.len);
            if link.latency_ns <= 50_000 && (bytes(index) != u64::from(index.len) || bytes(chunk.stream) != u64::from(page.len)) {
                missed.push((predicate, workers, link));
            }
        }
    }
    assert!(missed.is_empty(), "{missed:?}");
    Ok(())
}
