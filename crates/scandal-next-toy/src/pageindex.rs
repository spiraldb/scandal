#[path = "../../scandal-next-core/tests/driver/mod.rs"]
mod driver;

use std::cell::Cell as Clock;
use std::sync::Mutex;

use scandal::kernel::RowSet;
use scandal_next::lattice::{Bytes, Engine, Lattice, Object, Serial};
use scandal_next_core::{Config as Workers, Estimate, Link, Scan as Threaded};
use scandal_next_core::seam::serial::Stepped;
use scandal_next_core::seam::{Name, Span as ReadSpan};

use super::*;

#[test]
fn selective_reads() -> VortexResult<()> {
    let mut missed = vec![];
    let id = compare_with_mode(CompareOperator::Eq, CompareMode::TOTAL_ORDER, col("id"), lit(-9i64));
    let label = compare_with_mode(CompareOperator::Lt, CompareMode::TOTAL_ORDER, col("label"), lit("043"));
    for (field, filter, selected) in [
        (1, None, Some(RowSet::from_range(43..44))),
        (1, Some(id), None),
        (0, Some(label), None),
    ] {
        let mut input = rows();
        for (i, row) in input.iter_mut().enumerate() {
            let padding = if field == 1 { 31999 } else if i % 37 % 11 == 0 { 0 } else { 32000 };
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
        let make = |file: fn(u64) -> VortexResult<Plan>| -> VortexResult<_> {
            let query = Query {
                rows: selected.clone(), filter: filter.as_ref().map(|e| e.bind(&schema())).transpose()?,
                emit: project(&[field])?,
                ordered: true, wanted: Wanted::All };
            let mut l = Lattice::new(b"toy", Arc::new(file(data.len() as u64)?), query, VortexSession::empty())?;
            l.sources.push(Object { name: b"file".to_vec(), revision: vec![0] });
            Ok(l)
        };
        let links = [
            Estimate::default(),
            Estimate { bytes_per_s: 1_000_000_000, latency_ns: 50_000 },
            Estimate { bytes_per_s: 100_000_000, latency_ns: 30_000_000 },
        ];
        let runs = links.into_iter().flat_map(|link| [(0,link),(2,link)]);
        for (workers, link, reader) in runs.flat_map(|(w, l)| [file, format::file].map(|r| (w, l, r))) {
            let l = make(reader)?;
            let reads = Mutex::new(vec![]);
            let mut fetch = |_: Name<'_>, s: &ReadSpan| {
                reads.lock().unwrap().push(s.bytes.clone());
                Ok(Bytes(ByteBuffer::copy_from(&data[s.bytes.start as usize..s.bytes.end as usize])))
            };
            let batches = if workers == 0 && link == Estimate::default() {
                Serial::<Engine> { fetch: &mut fetch, pick: None, clock: &|| 0 }.run(&l).unwrap().batches
            } else if workers == 0 {
                // Serial's underlying core also accepts explicit link estimates.
                let now = Clock::new(0);
                let mut core = Stepped::<Engine,_,_>::start(&l, || now.get()).with_link(link);
                let mut flying = vec![];
                let mut out = vec![];
                while !core.done() {
                    let progress = core.turn(&mut flying).unwrap();
                    out.extend(std::iter::from_fn(|| core.next()));
                    assert!(progress || !flying.is_empty() || core.done());
                    // Stepped observes exposed delay at each stall. Simulate
                    // one completion there so it measures the specified link.
                    if !progress && let Some(read) = flying.pop() {
                        let read = read.take(now.get());
                        now.set(now.get() + link.latency_ns + read.span().len()*1_000_000_000/link.bytes_per_s);
                        let bytes = fetch(read.name(), read.span());
                        read.complete(bytes, now.get());
                    }
                }
                out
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
            if field == 0 {
                assert_eq!(actual.iter().map(number).collect::<Vec<_>>(), input[..43].iter().map(|r| r.0).collect::<Vec<_>>());
            } else {
                assert_eq!(actual.len(), 1);
                assert_eq!(text(&actual[0]), input[43].1);
            }
            let reads = reads.into_inner().unwrap();
            let fetched = RowSet::from_ranges(reads.clone());
            let bytes = |b: Block| fetched.intersect(&RowSet::from_range(b.offset..b.offset + u64::from(b.len))).len();
            eprintln!("field={field} selected={selected:?} workers={workers} {link:?} index={}/{} data={}/{} first={} {reads:?}",
                bytes(index), index.len, bytes(chunk.stream), chunk.stream.len, page.len);
            assert_eq!(fetched.len(), reads.iter().map(|r| r.end-r.start).sum::<u64>());
            let expected = if link.latency_ns == 30_000_000 {
                (0, u64::from(chunk.stream.len))
            } else {
                (u64::from(index.len), u64::from(page.len))
            };
            if (bytes(index),bytes(chunk.stream)) != expected {
                missed.push((field, selected.is_some(), workers, link));
            }
        }
    }
    assert!(missed.is_empty(), "{missed:?}");
    Ok(())
}
