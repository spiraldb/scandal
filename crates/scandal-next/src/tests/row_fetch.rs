use super::*;

#[test]
fn row_fetch_across_cuts() {
    let sparse =
        RowSet::from_indices(vec![9, 10, 30, 49, 50, 51, 89, 99, 100, 110, 130, 199, 200]).unwrap();
    for rows in [RowSet::empty(), sparse, RowSet::from_range(0..200)] {
        for limit in [None, Some(3)] {
            let plan = concat(
                [0, 100]
                    .map(|base| {
                        deleting(
                            flat(base, 100, [10, 7, 13], false),
                            Cell::ready(RowSet::from_range(50..52)),
                        )
                    })
                    .into(),
            );
            let scan = open(
                plan,
                Setup {
                    rows: Some(rows.clone()),
                    limit,
                    workers: 4,
                    projection: vec![0, 2],
                    filter: Some(lt(col("b"), 9)),
                    link: LinkEstimate::OBJECT_STORE,
                    ..Default::default()
                },
            );
            let mut got = vec![];
            loop {
                match scan.step().unwrap() {
                    Progress::Output(batch) => {
                        let ids: Vec<_> = batch.rows.to_runs_vec().into_iter().flatten().collect();
                        assert_eq!(ids.len(), batch.array.len());
                        for (id, pair) in ids.into_iter().zip(values(&batch)) {
                            assert_eq!(pair, [id as i64, -(id as i64)]);
                            got.push(id);
                        }
                    }
                    Progress::Done => break,
                    _ => {}
                }
                for read in scan.reads(64) {
                    let span = read.span();
                    let page = [10, 7, 13][span.object as usize];
                    let mut start = span.offset / 8;
                    while start < (span.offset + u64::from(span.len)) / 8 {
                        let end = (start + page).min((start / 100 + 1) * 100);
                        assert!(
                            rows.overlaps_range(start..end),
                            "unselected page {start}..{end}"
                        );
                        start = end;
                    }
                    scan.serve(read);
                }
            }
            let expected = (0..200)
                .filter(|&r| rows.contains(r) && !(50..52).contains(&(r % 100)) && r % 10 < 9);
            assert_eq!(
                got,
                expected
                    .take(limit.unwrap_or(200) as usize)
                    .collect::<Vec<_>>()
            );
        }
    }
}

#[test]
fn row_fetch_skips_files_and_address_holes() {
    let stride = Directory::STRIDE;
    let plan = Directory::lazy(root(3), 5, |file| {
        assert!(matches!(file, 1 | 3 | 4), "visited unselected file {file}");
        Cell::ready(Arc::new(flat(file as u64 * 100, 100, [10; 3], false)))
    });
    let rows = RowSet::from_indices(vec![
        stride + 3,
        stride + 100,
        3 * stride + 500,
        4 * stride + 3,
    ])
    .unwrap();
    let scan = open(
        plan,
        Setup {
            rows: Some(rows),
            workers: 4,
            projection: vec![0],
            ..Default::default()
        },
    );
    let mut got = vec![];
    loop {
        match scan.step().unwrap() {
            Progress::Output(batch) => {
                let ids = batch
                    .rows
                    .to_runs_vec()
                    .into_iter()
                    .flatten()
                    .map(Directory::locate);
                got.extend(ids.zip(values(&batch)));
            }
            Progress::Done => break,
            _ => {}
        }
        for read in scan.reads(64) {
            scan.serve(read)
        }
    }
    assert_eq!(got, [((1, 3), vec![103]), ((4, 3), vec![403])]);
    assert_eq!(scan.stats().bytes_read, 160);
}

#[test]
fn row_fetch_refines_even_when_a_whole_chunk_costs_less_than_a_round_trip() {
    let codec = plain();
    let chunk = leaf(&codec, 0, 0, 100);
    let index = Span {
        object: METADATA,
        offset: 0,
        len: 100,
    };
    let fine = Cell::read(index, move |_| {
        Ok(Step::Ready(
            Arc::new(pages(&codec, 0, 0, 100, 10, false)),
            8,
        ))
    });
    let scan = open(
        structure(vec![chunk.with_refine(fine).unwrap()]),
        Setup {
            rows: Some(RowSet::from_indices(vec![9, 21]).unwrap()),
            projection: vec![0],
            link: LinkEstimate::OBJECT_STORE,
            ..Default::default()
        },
    );
    same(run(&scan), vec![vec![9], vec![21]]);
    assert_eq!(scan.stats().bytes_read, 100 + 2 * 80);
}

#[test]
fn row_fetch_splits_one_leaf_without_renumbering_survivors() {
    let n = 400_000;
    let selection = RowSet::from_indices((0..n).filter(|r| r % 3 != 0).collect()).unwrap();
    let scan = open(
        flat(0, n, [n; 3], false),
        Setup {
            rows: Some(selection),
            projection: vec![],
            workers: 4,
            filter: Some(lt(col("b"), 3)),
            ..Default::default()
        },
    );
    let mut batches = 0;
    let mut got = Vec::new();
    loop {
        match scan.step().unwrap() {
            Progress::Output(batch) => {
                assert_eq!(batch.rows.len(), batch.array.len() as u64);
                batch.rows.visit_runs(|run| got.extend(run));
                batches += 1;
            }
            Progress::Done => break,
            _ => {}
        }
        for read in scan.reads(64) {
            scan.serve(read)
        }
    }
    assert!(batches > 1);
    assert_eq!(scan.stats().bytes_read, n * 8);
    assert_eq!(
        got,
        (0..n)
            .filter(|r| r % 3 != 0 && r % 10 < 3)
            .collect::<Vec<_>>()
    );
}
