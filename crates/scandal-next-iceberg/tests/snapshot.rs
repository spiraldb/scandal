#![cfg_attr(
    test,
    allow(
        clippy::cast_possible_truncation,
        clippy::clone_on_ref_ptr,
        clippy::expect_used,
        clippy::panic,
        clippy::tests_outside_test_module,
        clippy::unwrap_used,
        reason = "Test fixtures use bounded inputs and fail on unexpected results."
    )
)]
mod common;

use arrow_array::{Array, Int32Array, Int64Array, StructArray};
use arrow_schema::{DataType, Field};
use scandal::plan::FieldOrdinal;
use scandal::session::new_scan_session;
use scandal_next::scan::{Config, LinkEstimate, Progress, Query, Scan, Wanted};
use serde_json::json;
use vortex_array::{ExecutionCtx, VortexSessionExecute};
use vortex_arrow::{ArrowSessionExt, ExecuteArrowExt};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;
use vortex_expr::{Expression, col, eq, gt, is_not_null, lit, lt, not};

use common::{Row, Table};

#[derive(Default, Debug)]
struct ResultSet {
    rows: Vec<Row>,
    count: usize,
    reads: Vec<Vec<usize>>,
    bytes: u64,
}

fn scan(table: &Table, filter: Option<Expression>, project: bool) -> VortexResult<ResultSet> {
    let session = new_scan_session();
    let plan = table.plan(&session)?;
    let schema = session.arrow().to_arrow_schema(plan.dtype())?;
    let target = Field::new("", DataType::Struct(schema.fields().clone()), false);
    let filter = filter.map(|expr| expr.bind(plan.dtype())).transpose()?;
    let query = Query {
        rows: None,
        filter,
        emit: scandal_next::fields::Path::project(
            plan.dtype(),
            (0..if project { 4 } else { 0 })
                .map(|i| FieldOrdinal(i).into())
                .collect(),
        )?,
        ordered: true,
        wanted: Wanted::All,
    };
    let config = Config {
        memory: 1 << 20,
        link: LinkEstimate::OBJECT_STORE,

        ..Config::new(session.clone())
    };
    let scan = Scan::open(plan, query, config)?;
    let (mut worker, _other) = (scan.worker(), scan.worker());
    // One step can issue just part of a wave. Complete the whole wave in reverse.
    let mut pending = Vec::new();
    let mut ctx = session.create_execution_ctx();
    let mut out = ResultSet {
        reads: vec![vec![]; table.objects.len()],
        ..Default::default()
    };
    let mut wave = 0;
    loop {
        let action = worker.step(|| 0)?;
        if pending.len() < 1024
            && matches!(action, Progress::Continue | Progress::Idle)
            && let Some(read) = scan.next_read(0)
        {
            pending.push(read);
            continue;
        }
        match action {
            Progress::Output(batch) => {
                out.count += batch.array.len();
                if project {
                    rows(batch.array, &target, &mut ctx, &mut out.rows)?;
                }
            }
            Progress::Continue => {}
            Progress::Done => {
                assert_eq!(out.bytes, scan.stats().bytes_read);
                return Ok(out);
            }

            Progress::Idle => {
                assert!(!pending.is_empty());
                for read in pending.drain(..).rev() {
                    let span = read.span();
                    let id = span.object as usize;
                    out.reads[id].push(wave);
                    let start = span.offset as usize;
                    let bytes = &table.objects[id][start..start + span.len as usize];
                    out.bytes += bytes.len() as u64;
                    read.complete(0, Ok(ByteBuffer::copy_from(bytes)));
                }
                wave += 1;
            }
        }
    }
}

fn rows(
    batch: vortex_array::ArrayRef,
    target: &Field,
    ctx: &mut ExecutionCtx,
    out: &mut Vec<Row>,
) -> VortexResult<()> {
    let array = batch.execute_arrow(Some(target), ctx)?;
    let rows = array.as_any().downcast_ref::<StructArray>().unwrap();
    let int = |i| {
        rows.column(i)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
    };
    let x = rows
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    for i in 0..rows.len() {
        out.push((
            x.value(i),
            int(1).is_valid(i).then(|| int(1).value(i)),
            int(2).value(i),
            int(3).value(i),
        ));
    }
    Ok(())
}

/// The snapshot through the scan, which is given no object: every file is read
/// by the name that the plan lists it under. The rows, their number, and the reads of each file.
fn by_name(
    table: &Table,
    filter: Option<Expression>,
    project: bool,
) -> VortexResult<(Vec<Row>, usize, Vec<usize>)> {
    let session = new_scan_session();
    let plan = table.plan(&session)?;
    let schema = session.arrow().to_arrow_schema(plan.dtype())?;
    let target = Field::new("", DataType::Struct(schema.fields().clone()), false);
    let query = Query {
        rows: None,
        filter: filter.map(|expr| expr.bind(plan.dtype())).transpose()?,
        emit: scandal_next::fields::Path::project(
            plan.dtype(),
            (0..if project { 4 } else { 0 })
                .map(|i| FieldOrdinal(i).into())
                .collect(),
        )?,
        ordered: true,
        wanted: Wanted::All,
    };
    let mut reads = vec![0; table.objects.len()];
    let answer = image::scan(plan, query, &session, Default::default(), |name, span| {
        let id: usize = std::str::from_utf8(name.name.as_slice())
            .unwrap()
            .parse()
            .unwrap();
        reads[id] += 1;
        Ok(ByteBuffer::copy_from(
            &table.objects[id][span.start as usize..span.end as usize],
        ))
    })?;
    let (mut out, mut count, mut ctx) = (vec![], 0, session.create_execution_ctx());
    for batch in answer.batches {
        let array = batch.array;
        count += array.len();
        if project {
            rows(array, &target, &mut ctx, &mut out)?;
        }
    }
    Ok((out, count, reads))
}

#[test]
fn shared_positions_and_empty_projection() -> VortexResult<()> {
    let mut table = Table::default();
    for part in [1, 1, 2] {
        table.data(
            &(0..12).map(|x| (x, None, 13, part)).collect::<Vec<_>>(),
            2,
            false,
            false,
            false,
        );
    }
    let shared = table.positions(1, None, &[(0, 1), (0, 2), (1, 11)]);
    let excluded = table.vector(2, 2, &[0, 10]);
    let out = scan(&table, Some(eq(col("part"), lit(1_i32))), false)?;
    let session = new_scan_session();
    let (states, reads) = image::reduce(
        table.plan(&session)?,
        &session,
        &table.objects,
        |i| i.to_string().into_bytes(),
        vec![AggRequest::row_count()],
        Some(eq(col("part"), lit(1_i32))),
    );
    assert_eq!(states[0], 21u64.into());
    assert_eq!(reads[shared], 1);
    assert_eq!((reads[2], reads[excluded]), (0, 0));
    assert_eq!(out.count, 21);
    assert_eq!(out.reads[shared].len(), 1);
    assert!(out.reads[2].is_empty() && out.reads[excluded].is_empty());
    // Read by name, and with no evidence: the positions are still one read for two files.
    let (_, count, reads) = by_name(&table, Some(eq(col("part"), lit(1_i32))), false)?;
    assert_eq!((count, reads[shared]), (21, 1));
    eprintln!("shared position reads {:?}, bytes {}", out.reads, out.bytes);
    Ok(())
}

#[test]
fn footer_rejects_every_group() -> VortexResult<()> {
    let mut table = Table::default();
    let rows = (0..20).map(|x| (x, None, 13, 1)).collect::<Vec<_>>();
    table.data(&rows, 4, false, false, false);
    table.data[0]["data_file"]["lower_bounds"] = json!([]);
    let dv = table.vector(0, 1, &[1, 3, 14]);
    let out = scan(&table, Some(lt(col("x"), lit(0_i64))), true)?;
    assert_eq!(out.count, 0);
    assert_eq!(out.reads[0].len(), 1);
    assert!(out.reads[dv].is_empty());
    Ok(())
}

#[test]
fn invalid_delete_is_required_only_for_surviving_files() -> VortexResult<()> {
    let mut table = Table::default();
    table.data(&[(5, None, 13, 1)], 1, false, false, false);
    let dv = table.vector(0, 1, &[0]);
    table.objects[dv][12] ^= 1;
    let skipped = scan(&table, Some(lt(col("x"), lit(3_i64))), true)?;
    assert_eq!(skipped.bytes, 0);
    assert!(
        scan(&table, None, false)
            .unwrap_err()
            .to_string()
            .contains("CRC")
    );
    Ok(())
}

#[test]
fn overlapping_positions_are_a_union_and_out_of_bounds_fails() -> VortexResult<()> {
    let mut table = Table::default();
    let rows = (0..16).map(|x| (x, None, 13, 2)).collect::<Vec<_>>();
    table.data(&rows, 4, true, true, false);
    table.positions(2, Some(0), &[(0, 0), (0, 3), (0, 7)]);
    table.positions(2, Some(0), &[(0, 3), (0, 4), (0, 15)]);
    let out = scan(&table, None, true)?;
    let live: Vec<_> = rows
        .into_iter()
        .filter(|r| ![0, 3, 4, 7, 15].contains(&r.0))
        .collect();
    assert_eq!(out.rows, live);
    assert_eq!((out.reads[1].len(), out.reads[2].len()), (1, 1));
    table.positions(2, Some(0), &[(0, 16)]);
    assert!(
        scan(&table, None, false)
            .unwrap_err()
            .to_string()
            .contains("outside")
    );
    Ok(())
}

#[test]
fn many_groups_beyond_the_tail() -> VortexResult<()> {
    let mut table = Table::default();
    let rows = (0..40_000).map(|x| (x, None, 13, 1)).collect::<Vec<_>>();
    table.data(&rows, 1000, true, false, false);
    let positions = (0..40_000).step_by(3).collect::<Vec<_>>();
    table.vector(0, 1, &positions);
    let out = scan(&table, Some(gt(col("x"), lit(513_i64))), true)?;
    let live: Vec<_> = rows
        .into_iter()
        .filter(|r| r.0 > 513 && r.0 % 3 != 0)
        .collect();
    assert_eq!(out.rows, live);
    assert!(out.reads[0].len() > 1);
    assert_eq!(out.reads[1].len(), 1);
    eprintln!(
        "40 groups: {} data reads, {} delete reads, {} bytes",
        out.reads[0].len(),
        out.reads[1].len(),
        out.bytes
    );
    Ok(())
}

#[test]
fn random_snapshots() {
    let mut state = 123456789_u64;
    let mut pick = |n: u64| {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
        (state >> 32) % n
    };
    let (mut files, mut opened, mut deletes, mut read, mut bytes, mut together) =
        (0, 0, 0, 0, 0, 0);
    for case in 0..300 {
        let mut table = Table::default();
        let mut naive = vec![];
        let mut expected_reads = vec![];
        let cutoff = pick(180) as i64;
        let partition = pick(4) as i32;
        let kind = pick(5);
        let filter = match kind {
            0 | 1 => lt(col("x"), lit(cutoff)),
            2 => eq(col("part"), lit(partition)),
            3 => not(is_not_null(col("y"))),
            _ => gt(col("z"), lit(10_i32)),
        };
        for _ in 0..1 + pick(6) {
            let (part, base, n) = (pick(4) as i32, pick(150) as i64, 3 + pick(44));
            let stored = pick(2) == 0;
            let rate = [0, 1, 50, 99, 100][pick(5) as usize];
            let mut rows = vec![];
            let mut removed = vec![];
            for i in 0..n {
                let y = (stored && pick(4) != 0).then(|| pick(100) as i32);
                let z = if stored { pick(25) as i32 } else { 13 };
                let row = (base + i as i64, y, z, part);
                rows.push(row);
                if pick(100) < rate {
                    removed.push(i);
                } else if match kind {
                    0 | 1 => row.0 < cutoff,
                    2 => part == partition,
                    3 => y.is_none(),
                    _ => z > 10,
                } {
                    naive.push(row);
                }
            }
            let file = table.data(
                &rows,
                1 + pick(9) as usize,
                pick(2) == 0,
                pick(3) == 0,
                stored,
            );
            let delete = if removed.is_empty() {
                None
            } else if pick(2) == 0 {
                Some(table.vector(file, part, &removed))
            } else {
                let positions = removed.iter().map(|&i| (file, i)).collect::<Vec<_>>();
                Some(table.positions(part, Some(file), &positions))
            };
            let excluded = match kind {
                0 | 1 => base >= cutoff,
                2 => part != partition,
                _ => false,
            };
            expected_reads.push((file, delete, excluded));
        }
        let out =
            scan(&table, Some(filter.clone()), true).unwrap_or_else(|e| panic!("case {case}: {e}"));
        assert_eq!(out.rows, naive, "case {case}");
        let (named, _, reads) = by_name(&table, Some(filter), true)
            .unwrap_or_else(|e| panic!("case {case} by name: {e}"));
        assert_eq!(named, naive, "case {case} by name");
        // Without the predicate every name must resolve. With it, a
        // manifest exclusion should also prune the named scan.
        let (_, _, all) =
            by_name(&table, None, true).unwrap_or_else(|e| panic!("case {case} unfiltered: {e}"));
        assert!(all.iter().all(|reads| *reads > 0), "case {case}: {all:?}");
        bytes += out.bytes;
        for (file, delete, excluded) in expected_reads {
            assert_eq!(
                reads[file] > 0,
                !excluded,
                "case {case} by name, file {file}, {reads:?}"
            );
            if excluded && let Some(id) = delete {
                assert_eq!(reads[id], 0, "case {case} by name, delete {id}");
            }
            files += 1;
            opened += out.reads[file].len();
            assert_eq!(
                out.reads[file].len(),
                usize::from(!excluded),
                "case {case}, file {file}"
            );
            if let Some(id) = delete {
                deletes += 1;
                read += out.reads[id].len();
                assert!(
                    out.reads[id].len() <= usize::from(!excluded),
                    "case {case}, delete {id}"
                );
                if kind <= 2 && !excluded {
                    assert_eq!(out.reads[id].len(), 1);
                }
                if !out.reads[id].is_empty() && out.reads[id] == out.reads[file] {
                    together += 1;
                }
            }
        }
    }
    eprintln!(
        "300 snapshots: opened {opened}/{files}, deletes {read}/{deletes}, together {together}, {bytes} bytes"
    );
}

#[test]
fn promoted_column_in_footer_read() -> VortexResult<()> {
    let rows = [(-7, None, 13, 1), (42, None, 13, 1)];
    for delta in [false, true] {
        let mut table = Table {
            delta,
            ..Table::default()
        };
        table.data(&rows, rows.len(), true, false, false);
        assert!(table.objects[0].len() <= 64 << 10);
        let out = scan(&table, None, true)?;
        assert_eq!(out.rows, rows);
        assert_eq!(out.reads[0].len(), 1);
    }
    Ok(())
}

#[path = "../../scandal-next/tests/support/aggregate.rs"]
mod aggregate;
#[path = "../../scandal-next/tests/support/image.rs"]
mod image;
use scandal::plan::{AggRequest, IntegerSum, SumWidth};
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::aggregate_fn::fns::{max::Max, min::Min};

#[test]
fn exact_uses_logical_fields_and_live_rows() -> VortexResult<()> {
    let session = new_scan_session();
    let mut table = Table::default();
    // old (i32, no id) -> x (i64), absent y and z. The next file
    // physically supplies z despite its initial default.
    table.data(
        &[(-99, None, 13, 1), (2, None, 13, 1)],
        2,
        true,
        true,
        false,
    );
    table.vector(0, 1, &[0]);
    table.data(
        &[(7, Some(5), 41, 2), (100, None, 2, 2)],
        2,
        false,
        false,
        true,
    );
    table.positions(2, Some(2), &[(2, 1)]);
    let plan = table.plan(&session)?;
    let field = |i, f| AggRequest::top_field(plan.dtype(), FieldOrdinal(i), f);
    let sum = IntegerSum.bind(SumWidth::Wide);
    let requests = vec![
        field(0, Min.bind(Default::default()))?,
        field(0, Max.bind(Default::default()))?,
        field(1, sum.clone())?,
        field(2, sum)?,
    ];
    let (v, _) = aggregate::reduce(plan, &session, &table.objects, requests, None, None);
    assert_eq!(v[..2], [2i64.into(), 7i64.into()]);
    assert_eq!(IntegerSum::wide_value(&v[2])?, Some(5));
    assert_eq!(IntegerSum::wide_value(&v[3])?, Some(54));
    Ok(())
}

#[path = "../../scandal-next/tests/support/shares.rs"]
mod shares;

#[test]
fn shares_match_source() {
    let session = new_scan_session();
    let mut table = Table::default();
    for part in [1, 2, 3] {
        let rows = (0..3000_i64).map(|x| {
            (
                (x * 7919 + i64::from(part)) % 9001,
                (x % 5 != 0).then_some(x as i32),
                13,
                part,
            )
        });
        table.data(&rows.collect::<Vec<_>>(), 700, part == 2, false, false);
    }
    table.positions(1, None, &(0..900).map(|i| (0, i * 3)).collect::<Vec<_>>());
    table.vector(1, 2, &(1000..2000).collect::<Vec<_>>());
    let files: Vec<_> = table
        .objects
        .iter()
        .enumerate()
        .map(|(i, bytes)| {
            (
                scandal_next::plan::Object {
                    name: i.to_string().into_bytes(),
                    revision: vec![],
                },
                bytes,
            )
        })
        .collect();
    let key = table
        .plan(&session)
        .unwrap()
        .dtype()
        .as_struct_fields()
        .names()[0]
        .to_string();
    shares::check(
        || table.plan(&session).unwrap(),
        &files,
        &session,
        &key,
        &[0, 1, 2, 3],
        (1..=3i32).flat_map(|part| {
            (0..3000i64)
                .filter(move |&x| {
                    !(part == 1 && x < 2700 && x % 3 == 0 || part == 2 && (1000..2000).contains(&x))
                })
                .map(move |x| {
                    let at = (part - 1) as u64 * scandal_next::plan::Directory::STRIDE + x as u64;
                    (
                        at,
                        vec![
                            ((x * 7919 + i64::from(part)) % 9001).into(),
                            None::<i32>.into(),
                            13i32.into(),
                            part.into(),
                        ],
                    )
                })
        }),
    );
}
