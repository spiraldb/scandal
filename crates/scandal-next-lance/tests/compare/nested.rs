//! Count reads starting with the footer. A parent mask is available in
//! every descendant, including the last field of a wide nullable struct.
use std::task::Poll;

use arrow::buffer::OffsetBuffer;
use arrow_array::cast::AsArray;
use scandal_next::fields::Path;
use scandal_next::gather::Gather;
use scandal_next::kernel::RowSet;
use scandal_next::plan::Plan;
use vortex_expr::get_item;

use super::*;

fn disk(batch: &RecordBatch) -> Disk {
    Disk {
        file: write(
            batch,
            &Options {
                version: ConcreteFileVersion::V2_2,
                page: 8 << 20,
                rows: batch.num_rows(),
                settings: vec![],
            },
        ),
        reads: Count::new(0),
        bytes: Count::new(0),
    }
}

fn open(disk: &Disk, session: &VortexSession) -> VortexResult<Arc<Plan>> {
    disk.reads.set(0);
    disk.bytes.set(0);
    let root = scandal_next_lance::open(0, disk.file.len() as u64, session);
    Ok(Arc::clone(&*scandal_next::seam::load(
        &root,
        session,
        |s| Ok(disk.read(s.offset, s.len as usize)),
    )?))
}

fn config(session: &VortexSession) -> Config {
    Config {
        link: LinkEstimate {
            latency_ns: 1,
            bytes_per_s: 3_000_000_000,
        },
        objects: vec![Object {
            name: b"file".to_vec(),
            revision: vec![],
        }]
        .into(),
        ..Config::new(session.clone())
    }
}

#[test]
fn one_wide_subfield() -> VortexResult<()> {
    let session = scandal_next::session::new_scan_session();
    let mut rng = Rng(107);
    let rows = 32_768;
    let width = 24;
    let values = (0..width)
        .map(|_| {
            Arc::new(Int64Array::from_iter_values(
                (0..rows).map(|_| rng.next() as i64),
            )) as ArrayRef
        })
        .collect::<Vec<_>>();
    let fields = (0..width)
        .map(|i| Field::new(format!("n{i}"), DataType::Int64, false))
        .collect::<Vec<_>>();
    let a = StructArray::new(
        fields.into(),
        values,
        Some((0..rows).map(|i| i % 7 != 0).collect()),
    );
    let s = StructArray::new(
        vec![Field::new("a", a.data_type().clone(), true)].into(),
        vec![Arc::new(a)],
        Some((0..rows).map(|i| i % 11 != 0).collect()),
    );
    let batch = RecordBatch::try_from_iter_with_nullable([("s", Arc::new(s) as ArrayRef, true)])?;
    let disk = disk(&batch);
    let run = |path: &[usize], rows, filter: Option<Expression>| -> VortexResult<_> {
        let plan = open(&disk, &session)?;
        let path: Vec<_> = path.iter().copied().map(FieldOrdinal).collect();
        let query = Query {
            rows,
            filter: filter.map(|expr| expr.bind(plan.dtype())).transpose()?,
            emit: Path::project(plan.dtype(), vec![path.as_slice().into()])?,
            ordered: true,
            wanted: Wanted::All,
        };
        let config = config(&session);
        let link = config.link;
        let batches = drive(&Scan::open(plan, query, config)?, &disk, link)?;
        let bytes = disk.bytes.get();
        println!(
            "{path:?} {} rows, {} reads, {bytes} bytes",
            batches.iter().map(|a| a.len()).sum::<usize>(),
            disk.reads.get()
        );
        Ok((batches, bytes))
    };
    let (_, whole) = run(&[0], None, None)?;
    let (all, one) = run(&[0, 0, width - 1], None, None)?;
    assert_eq!(all.iter().map(|a| a.len()).sum::<usize>(), rows);
    // Two leaf payloads would exceed this bound even with perfect coalescing.
    assert!(one < whole * 2 / width as u64);
    let (few, small) = run(&[0, 0, width - 1], Some(RowSet::from_range(123..124)), None)?;
    assert!(small < one / 2);
    let got = common::arrow(few[0].clone(), &session);
    assert_eq!(
        got.as_struct().column(0).as_ref(),
        batch
            .column(0)
            .as_struct()
            .column(0)
            .as_struct()
            .column(width - 1)
            .slice(123, 1)
            .as_ref()
    );
    let pred = eq(get_item("n0", get_item("a", col("s"))), lit(-1_i64));
    let (empty, filtered) = run(&[0, 0, width - 1], None, Some(pred))?;
    assert!(empty.is_empty());
    assert!(filtered < whole * 2 / width as u64);
    Ok(())
}

#[test]
fn take_repeated_rows_across_different_chunk_boundaries() -> VortexResult<()> {
    let session = scandal_next::session::new_scan_session();
    let rows = 2048;
    let mut rng = Rng(12);
    let nums = Int64Array::from_iter_values((0..rows * 2).map(|_| rng.next() as i64));
    let text = StringArray::from_iter_values((0..rows * 2).map(|i| format!("{i:016x}").repeat(32)));
    let entries = StructArray::from(vec![
        (
            Arc::new(Field::new("num", DataType::Int64, false)),
            Arc::new(nums) as ArrayRef,
        ),
        (
            Arc::new(Field::new("text", DataType::Utf8, false)),
            Arc::new(text) as ArrayRef,
        ),
    ]);
    let array = ListArray::new(
        Arc::new(Field::new("item", entries.data_type().clone(), false)),
        OffsetBuffer::from_lengths(vec![2; rows]),
        Arc::new(entries),
        None,
    );
    let batch = RecordBatch::try_from_iter([("records", Arc::new(array) as ArrayRef)])?;
    let disk = disk(&batch);
    let plan = open(&disk, &session)?;
    let gather = Gather::open(plan, vec![0], config(&session))?;
    let ids = [1551, 8, 8, 173];
    gather.announce(0, ids.into())?;
    gather.end();
    let result = loop {
        let mut progress = gather.turn()?;
        while let Some(read) = gather.next_read(0) {
            let span = read.span();
            read.complete(0, Ok(disk.read(span.offset, span.len as usize)));
            progress = true;
        }
        if let Poll::Ready(Some(batch)) = gather.pop()? {
            break batch.array;
        }
        assert!(progress);
    };
    let take = arrow_select::take::take(batch.column(0), &UInt64Array::from(ids.to_vec()), None)?;
    let want = RecordBatch::try_from_iter([("records", take)])?;
    assert_eq!(
        common::arrow(result, &session).as_ref(),
        expected(&want, None, &[0], &session).as_ref()
    );
    println!(
        "take {} reads, {} of {} bytes",
        disk.reads.get(),
        disk.bytes.get(),
        disk.file.len()
    );
    assert!(disk.bytes.get() < disk.file.len() as u64 / 4);
    Ok(())
}
