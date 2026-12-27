#[path = "../../scandal-next/tests/support/image.rs"]
mod image;

use scandal::kernel::RowSet;
use scandal_next::scan::LinkEstimate;

use super::*;

#[test]
fn selective_reads() -> VortexResult<()> {
    let mut missed = vec![];
    let id = compare_with_mode(
        CompareOperator::Eq,
        CompareMode::TOTAL_ORDER,
        col("id"),
        lit(-9i64),
    );
    let label = compare_with_mode(
        CompareOperator::Lt,
        CompareMode::TOTAL_ORDER,
        col("label"),
        lit("043"),
    );
    for (field, filter, selected) in [
        (1, None, Some(RowSet::from_range(43..44))),
        (1, Some(id), None),
        (0, Some(label), None),
    ] {
        let mut input = rows();
        for (i, row) in input.iter_mut().enumerate() {
            let padding = if field == 1 {
                31999
            } else if i % 37 % 11 == 0 {
                0
            } else {
                32000
            };
            row.1 = Some(format!("{i:03}{}", "x".repeat(padding)));
        }
        let [data, _] = write(&input, true, &[]);
        let end = data.len() - 8;
        let len = u64::from_le_bytes(data[end..].try_into().unwrap()) as usize;
        let footer: Footer = serde_json::from_slice(&data[end - len..end]).unwrap();
        let chunk = &footer.groups[1][1];
        let index = chunk.index.unwrap();
        let table: Index =
            serde_json::from_slice(&data[index.offset as usize..][..index.len as usize]).unwrap();
        let page = table.pages[0].data;
        let make = |file: fn(u64) -> VortexResult<Plan>| -> VortexResult<_> {
            let query = Query {
                rows: selected.clone(),
                filter: filter.as_ref().map(|e| e.bind(&schema())).transpose()?,
                emit: project(&[field])?,
                ordered: true,
                wanted: Wanted::All,
            };
            Ok((Arc::new(file(data.len() as u64)?), query))
        };
        let links = [
            LinkEstimate::LOCAL_DISK,
            LinkEstimate {
                bytes_per_s: 1_000_000_000,
                latency_ns: 50_000,
            },
            LinkEstimate {
                bytes_per_s: 100_000_000,
                latency_ns: 30_000_000,
            },
        ];
        let runs = links.into_iter().flat_map(|link| [(1, link), (2, link)]);
        for (workers, link, reader) in
            runs.flat_map(|(w, l)| [file, format::file].map(|r| (w, l, r)))
        {
            let (plan, query) = make(reader)?;
            let mut reads = vec![];
            let setup = image::Setup {
                sources: image::one(b"file"),
                workers,
                link: Some(link),
                ..Default::default()
            };
            let batches = image::scan(plan, query, &VortexSession::empty(), setup, |_, span| {
                reads.push(span.clone());
                Ok(ByteBuffer::copy_from(
                    &data[span.start as usize..span.end as usize],
                ))
            })?
            .batches;
            let mut ctx = ExecutionCtx::new(VortexSession::empty());
            let mut actual = vec![];
            for batch in batches {
                let array = batch.array.execute::<StructArray>(&mut ctx)?;
                let field = array.unmasked_field(0);
                for i in 0..array.len() {
                    actual.push(field.execute_scalar(i, &mut ctx)?);
                }
            }
            if field == 0 {
                assert_eq!(
                    actual.iter().map(number).collect::<Vec<_>>(),
                    input[..43].iter().map(|r| r.0).collect::<Vec<_>>()
                );
            } else {
                assert_eq!(actual.len(), 1);
                assert_eq!(text(&actual[0]), input[43].1);
            }
            let fetched = RowSet::from_ranges(reads.clone());
            let bytes = |b: Block| {
                fetched
                    .intersect(&RowSet::from_range(b.offset..b.offset + u64::from(b.len)))
                    .len()
            };
            eprintln!(
                "field={field} selected={selected:?} workers={workers} {link:?} index={}/{} data={}/{} first={} {reads:?}",
                bytes(index),
                index.len,
                bytes(chunk.stream),
                chunk.stream.len,
                page.len
            );
            assert_eq!(
                fetched.len(),
                reads.iter().map(|r| r.end - r.start).sum::<u64>()
            );
            let expected = if link.latency_ns == 30_000_000 {
                (0, u64::from(chunk.stream.len))
            } else {
                (u64::from(index.len), u64::from(page.len))
            };
            if (bytes(index), bytes(chunk.stream)) != expected {
                missed.push((field, selected.is_some(), workers, link));
            }
        }
    }
    assert!(missed.is_empty(), "{missed:?}");
    Ok(())
}
