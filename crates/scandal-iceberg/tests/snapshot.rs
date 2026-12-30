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
#[path = "snapshot/mixed.rs"]
mod mixed;
#[path = "../../scandal/tests/support/shards.rs"]
mod shards;

use scandal::gather::Gather;
use scandal::plan::Directory;
use std::sync::Arc;
use std::task::Poll;

use apache_avro::{Schema as AvroSchema, Writer, types::Value as AvroValue};
use arrow_array::types::Int32Type;
use arrow_array::{
    Array, ArrayRef as ArrowRef, Decimal128Array, Float32Array, Int32Array, Int64Array, ListArray,
    RecordBatch, StringArray, StructArray,
};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use parquet::file::metadata::{ParquetMetaDataReader, ParquetMetaDataWriter};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use scandal::plan::FieldOrdinal;
use scandal::plan::Plan;
use scandal::scan::{Config, LinkEstimate, Progress, Query, Scan, Wanted};
use scandal::session::new_scan_session;
use scandal_iceberg::metadata::{SnapshotSelector, TableMetadata};
use scandal_iceberg::open::{Selector, metadata};
use serde_json::json;
use vortex_array::dtype::{DecimalDType, Nullability};
use vortex_array::scalar::{DecimalValue, Scalar};
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator};
use vortex_array::{ExecutionCtx, VortexSessionExecute};
use vortex_arrow::{ArrowSessionExt, ExecuteArrowExt};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;
use vortex_expr::{Expression, col, compare_with_mode, eq, gt, is_not_null, lit, lt, not};

use common::{Row, Table};

#[derive(Default, Debug)]
struct ResultSet {
    rows: Vec<Row>,
    count: usize,
    reads: Vec<Vec<usize>>,
    peak: usize,
    bytes: u64,
}

fn scan(table: &Table, filter: Option<Expression>, project: bool) -> VortexResult<ResultSet> {
    drive(table, filter, project, false)
}
fn drive(
    table: &Table,
    filter: Option<Expression>,
    project: bool,
    work: bool,
) -> VortexResult<ResultSet> {
    let session = new_scan_session();
    let plan = table.plan(&session)?;
    run_plan(table, plan, session, filter, project, work, None)
}

fn run_plan(
    table: &Table,
    plan: Arc<Plan>,
    session: vortex_session::VortexSession,
    filter: Option<Expression>,
    project: bool,
    work: bool,
    store: Option<Arc<scandal::values::Store>>,
) -> VortexResult<ResultSet> {
    let schema = session.arrow().to_arrow_schema(plan.dtype())?;
    let target = Field::new("", DataType::Struct(schema.fields().clone()), false);
    let filter = filter.map(|expr| expr.bind(plan.dtype())).transpose()?;
    let query = Query {
        rows: None,
        filter,
        emit: scandal::fields::Path::project(
            plan.dtype(),
            (0..if project {
                4
            } else if work {
                1
            } else {
                0
            })
                .map(|i| FieldOrdinal(i).into())
                .collect(),
        )?,
        ordered: true,
        wanted: Wanted::All,
    };
    let config = Config {
        store,
        memory: if work { 64 << 20 } else { 1 << 20 },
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
                if project {
                    rows(batch.array, &target, &mut ctx, &mut out.rows)?;
                }
            }
            Progress::Continue => {}
            Progress::Done => {
                let stats = scan.stats();
                out.count = stats.rows_delivered as usize;
                out.bytes = stats.bytes_read;
                out.peak = stats.peak_bytes;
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
        emit: scandal::fields::Path::project(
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

fn object(i: usize) -> scandal::plan::Object {
    scandal::plan::Object {
        name: i.to_string().into_bytes(),
        revision: b"iceberg-immutable".to_vec(),
    }
}

#[test]
fn empty_main_uses_the_current_iceberg_schema() -> VortexResult<()> {
    let session = new_scan_session();
    for snapshot in [json!(null), json!(-1)] {
        let doc = json!({
            "format-version": 2, "table-uuid": "12345678-1234-1234-1234-123456789abc",
            "location": "file:///example", "last-updated-ms": 1700000000000_i64,
            "last-column-id": 1, "last-sequence-number": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "default-spec-id": 0, "last-partition-id": 999,
            "sort-orders": [{"order-id": 0, "fields": []}], "default-sort-order-id": 0,
            "schemas": [{"type": "struct", "schema-id": 3, "fields": [
                {"id": 1, "name": "n", "type": "long", "required": true}
            ]}],
            "current-schema-id": 3, "current-snapshot-id": snapshot, "snapshots": []
        })
        .to_string();
        // PyIceberg StaticTable.scan().to_arrow() returns no rows and one required int64.
        let expected = Schema::new(vec![Field::new("n", DataType::Int64, false)]);
        let open = |selector| {
            let cell = metadata("v1.metadata.json", doc.len() as u64, selector, &session)?;
            scandal::seam::load(&cell, &session, |_| {
                Ok(ByteBuffer::copy_from(doc.as_bytes()))
            })
        };
        for selector in [Selector::Current, Selector::Ref("main".into())] {
            let table = open(selector)?;
            assert_eq!(table.dtype, session.arrow().from_arrow_schema(&expected)?);
            assert!(table.list.is_none());
        }
        assert!(open(Selector::Ref("unknown".into())).is_err());
    }
    Ok(())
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
    let plan = table.plan(&session)?;
    // Three files of twelve rows, with holes and both kinds of deletes.
    assert_eq!(plan.count(&session).physical, 36);
    assert!(plan.rows() > plan.count(&session).physical);
    assert!(!plan.is_dense());
    let counts = plan.count(&session);
    assert_eq!((counts.lower, counts.upper), (28, 34));
    let (states, reads) = image::reduce(
        plan.clone(),
        &session,
        &table.objects,
        object,
        vec![AggRequest::row_count()],
        None,
    );
    assert_eq!(states[0], 31u64.into());
    assert_eq!(reads[shared], 1);
    assert!(
        reads
            .iter()
            .enumerate()
            .all(|(i, &n)| i == shared || n == 0),
        "{reads:?}"
    );
    let (states, reads) = image::reduce(
        plan,
        &session,
        &table.objects,
        object,
        vec![AggRequest::row_count()],
        Some(eq(col("part"), lit(1_i32))),
    );
    assert_eq!(states[0], 21u64.into());
    assert_eq!(reads[shared], 1);
    assert_eq!((reads[2], reads[excluded]), (0, 0));
    assert_eq!(out.count, 21);
    assert_eq!(out.reads[shared].len(), 1);
    assert!(out.reads[2].is_empty() && out.reads[excluded].is_empty());
    // Reading by name without statistics still shares one position read across both files.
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
    table.data(
        &[(5, None, 13, 1), (6, None, 13, 1)],
        2,
        false,
        false,
        false,
    );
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

shards::tests!(random_snapshots, 300);

fn random_snapshots(seeds: std::ops::Range<u64>) {
    let mut state = 123456789_u64;
    let mut pick = |n: u64| {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
        (state >> 32) % n
    };
    let (mut files, mut opened, mut deletes, mut read, mut bytes, mut together) =
        (0, 0, 0, 0, 0, 0);
    let cases = seeds.end - seeds.start;
    // All snapshots share a random stream. Consume earlier draws without writing any files.
    for case in 0..seeds.end {
        let selected = case >= seeds.start;
        if selected {
            eprintln!("SCANDAL_SEED={case}");
        }
        let mut table = Table::default();
        let mut naive = vec![];
        let mut expected_reads = vec![];
        let mut live = Some(0);
        let mut physical = vec![];
        let mut idless = false;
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
            let group = 1 + pick(9) as usize;
            let narrow = pick(2) == 0;
            let mapped = pick(3) == 0;
            idless |= mapped;
            let is_dv = pick(2) == 0;
            if !selected {
                continue;
            }
            let file = table.data(&rows, group, narrow, mapped, stored);
            let delete = if removed.is_empty() {
                None
            } else if is_dv {
                Some(table.vector(file, part, &removed))
            } else {
                let positions = removed.iter().map(|&i| (file, i)).collect::<Vec<_>>();
                Some(table.positions(part, Some(file), &positions))
            };
            physical.push((base, part, n));
            live = live
                .filter(|_| is_dv || removed.is_empty())
                .map(|sum| sum + n - removed.len() as u64);
            let excluded = match kind {
                0 | 1 => base >= cutoff,
                2 => part != partition,
                _ => false,
            };
            let all_deleted_dv = is_dv && removed.len() == n as usize;
            expected_reads.push((file, delete, excluded, all_deleted_dv));
        }
        if !selected {
            continue;
        }
        let session = new_scan_session();
        let plan = table.plan(&session).unwrap();
        assert_eq!(plan.count(&session).exact(), live, "case {case}");
        let x = plan.resident_zones(FieldOrdinal(0), &session).unwrap();
        let part = plan.resident_zones(FieldOrdinal(3), &session).unwrap();
        let mut ctx = session.create_execution_ctx();
        let mut end = 0;
        for (i, (base, key, n)) in physical.into_iter().enumerate() {
            end += n;
            assert_eq!(part.row_ends()[i], end);
            let range = part.claim(i, &mut ctx).unwrap();
            assert_eq!(range.min, Some(key.into()));
            assert_eq!(range.upper.unwrap().0, key.into());
            assert_eq!(range.null_count, Some(0));
            // Int and long writers supply only a lower bound, including
            // where the schema now names the old field differently.
            let range = x.claim(i, &mut ctx).unwrap();
            assert_eq!(range.min, Some(base.into()));
            assert!(range.upper.is_none());
        }
        assert_eq!(plan.count(&session).physical, end);
        let out =
            scan(&table, Some(filter.clone()), true).unwrap_or_else(|e| panic!("case {case}: {e}"));
        assert_eq!(out.rows, naive, "case {case}");
        let (named, _, reads) = by_name(&table, Some(filter), true)
            .unwrap_or_else(|e| panic!("case {case} by name: {e}"));
        assert_eq!(named, naive, "case {case} by name");
        // Without the predicate every name not proven empty by a Puffin DV must resolve.
        // With it, a manifest exclusion should also prune the named scan.
        let (unfiltered, _, all) =
            by_name(&table, None, true).unwrap_or_else(|e| panic!("case {case} unfiltered: {e}"));
        if idless {
            let session = new_scan_session();
            let mut meta: serde_json::Value = serde_json::from_slice(common::TABLE).unwrap();
            meta["properties"] = json!({});
            meta["last-column-id"] = json!(4);
            meta["schemas"][0]["fields"][0]["name"] = json!("old");
            let mut previous = meta["schemas"][0].clone();
            previous["schema-id"] = json!(0);
            match case % 5 {
                0 => previous["schema-id"] = json!(2),  // schema zero pruned
                1 => meta["last-column-id"] = json!(5), // unknown field
                2 => previous["fields"][1]["name"] = json!("renamed"),
                3 => meta["last-column-id"] = json!(null),
                _ => {}
            }
            meta["schemas"].as_array_mut().unwrap().push(previous);
            let plan = table.with_metadata(&session, 10, meta).unwrap();
            let result = run_plan(&table, plan, session, None, true, false, None);
            if case % 5 == 4 {
                assert_eq!(result.unwrap().rows, unfiltered, "case {case}");
            } else {
                let err = result.unwrap_err().to_string();
                assert!(
                    err.contains("schema.name-mapping.default"),
                    "case {case}: {err}"
                );
            }
        }
        bytes += out.bytes;
        for (file, delete, excluded, all_deleted_dv) in expected_reads {
            assert!(
                all[file] > 0,
                "case {case} unfiltered, file {file}, {all:?}"
            );
            if let Some(id) = delete {
                assert_eq!(
                    all[id] > 0,
                    !all_deleted_dv,
                    "case {case} unfiltered, delete {id}, {all:?}"
                );
            }
            assert_eq!(
                reads[file] > 0,
                !excluded,
                "case {case} by name, file {file}, {reads:?}"
            );
            if (excluded || all_deleted_dv)
                && let Some(id) = delete
            {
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
                    out.reads[id].len() <= usize::from(!(excluded || all_deleted_dv)),
                    "case {case}, delete {id}"
                );
                if kind <= 2 && !(excluded || all_deleted_dv) {
                    assert_eq!(out.reads[id].len(), 1);
                }
                if !out.reads[id].is_empty() && out.reads[id] == out.reads[file] {
                    together += 1;
                }
            }
        }
    }
    eprintln!(
        "{cases} snapshots: opened {opened}/{files}, deletes {read}/{deletes}, together {together}, {bytes} bytes"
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

#[path = "../../scandal/tests/support/aggregate.rs"]
mod aggregate;
#[path = "../../scandal/tests/support/image.rs"]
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

#[path = "../../scandal/tests/support/shares.rs"]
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
        .map(|(i, bytes)| (object(i), bytes))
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
                    let at = (part - 1) as u64 * scandal::plan::Directory::STRIDE + x as u64;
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

#[test]
fn widened_columns_keep_exact_group_zones_and_drop_inexact_bounds() -> VortexResult<()> {
    let avro = |schema: &str, rows: Vec<serde_json::Value>| -> Vec<u8> {
        let schema = AvroSchema::parse_str(schema).unwrap();
        let mut writer = Writer::new(&schema, Vec::new()).unwrap();
        for row in rows {
            writer
                .append_value(AvroValue::try_from(row).unwrap().resolve(&schema).unwrap())
                .unwrap();
        }
        writer.into_inner().unwrap()
    };

    // Group 0..4 matches distinct narrow types; padding keeps every data chunk outside the 64 KiB footer tail.
    let n = 8usize;
    let mut x_vals = Vec::new();
    let mut f_vals = Vec::new();
    let mut d_vals = Vec::new();
    let mut s_vals = Vec::new();
    for g in 0..4 {
        for i in 0..n {
            x_vals.push((g * 100 + i) as i32);
            f_vals.push(match (g, i) {
                // Group 0: negative and positive values <= -1.0
                (0, _) => Some(-10.0_f32 + i as f32),
                // Group 1: signed zeros (-0.0 and -2.0..-0.0) -> max is -0.0, widened to +0.0!
                (1, 0) => Some(-0.0_f32),
                (1, _) => Some(-(i as f32)),
                // Group 2: contains NaN alongside small values
                (2, 0) => Some(f32::NAN),
                (2, _) => Some(1.0_f32 + i as f32),
                // Group 3: clean positive range 50.0..57.0 with one null
                (3, 0) => None,
                (3, _) => Some(50.0_f32 + i as f32),
                _ => unreachable!(),
            });
            d_vals.push(if i == 1 && g == 3 {
                None
            } else {
                Some(((g * 1000 + i) * 25) as i128)
            });
            // Long strings so truncated string bounds (truncate_length = 4) are inexact.
            s_vals.push(format!("grp{g}_payload_{i:04}"));
        }
    }

    let field_with_id = |name: &str, dt: DataType, nullable: bool, id: i32| {
        let mut f = Field::new(name, dt, nullable);
        f.metadata_mut().insert("PARQUET:field_id", id.to_string());
        f
    };
    let phys_schema = Arc::new(Schema::new(vec![
        field_with_id("x", DataType::Int32, false, 1),
        field_with_id("f", DataType::Float32, true, 2),
        field_with_id("d", DataType::Decimal128(9, 2), true, 3),
        field_with_id("s", DataType::Utf8, false, 4),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&phys_schema),
        vec![
            Arc::new(Int32Array::from(x_vals.clone())) as ArrowRef,
            Arc::new(Float32Array::from(f_vals.clone())),
            Arc::new(
                Decimal128Array::from(d_vals.clone())
                    .with_precision_and_scale(9, 2)
                    .unwrap(),
            ),
            Arc::new(StringArray::from(s_vals.clone())),
        ],
    )
    .unwrap();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(n))
        .set_dictionary_enabled(false)
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_statistics_truncate_length(Some(4))
        .build();
    let mut parquet_bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut parquet_bytes, phys_schema, Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    // Place 64 KiB of zero padding between the data/index section and the rewritten footer so
    // the initial 64 KiB trailer read fetches the complete footer in 1 read while every data
    // chunk sits before the tail and requires its own read when not pruned.
    let meta = ParquetMetaDataReader::new()
        .parse_and_finish(&ByteBuffer::copy_from(&parquet_bytes).into_bytes())
        .unwrap();
    parquet_bytes.resize(parquet_bytes.len() + (1 << 16), 0);
    ParquetMetaDataWriter::new(&mut parquet_bytes, &meta)
        .finish()
        .unwrap();

    // Table schema widens: int -> long, float -> double, decimal(9,2) -> decimal(18,2),
    // required string -> optional string (whose 4-byte truncated max bound is inexact!).
    let table_json = br#"{
        "format-version":3,"table-uuid":"widen","next-row-id":1000,
        "current-schema-id":1,"current-snapshot-id":10,
        "snapshots":[{"snapshot-id":10,"manifest-list":"list","schema-id":1,"sequence-number":1}],
        "partition-specs":[{"spec-id":0,"fields":[]}],
        "schemas":[{"schema-id":1,"fields":[
            {"id":1,"name":"x","type":"long","required":true},
            {"id":2,"name":"f","type":"double","required":false},
            {"id":3,"name":"d","type":"decimal(18, 2)","required":false},
            {"id":4,"name":"s","type":"string","required":false}]}]
    }"#;
    let list_schema = r#"{"type":"record","name":"manifest_file","fields":[
        {"name":"manifest_path","type":"string"},{"name":"manifest_length","type":"long"},
        {"name":"partition_spec_id","type":"int"},{"name":"content","type":"int"},
        {"name":"sequence_number","type":"long"},{"name":"added_snapshot_id","type":"long"}]}"#;
    let manifest_schema = r#"{"type":"record","name":"entry","fields":[
        {"name":"status","type":"int"},
        {"name":"data_file","type":{"type":"record","name":"file","fields":[
            {"name":"content","type":"int"},{"name":"file_format","type":"string"},
            {"name":"file_path","type":"string"},{"name":"record_count","type":"long"},
            {"name":"file_size_in_bytes","type":"long"},
            {"name":"partition","type":{"type":"record","name":"partition","fields":[]}}
        ]}}]}"#;
    let manifest_bytes = avro(
        manifest_schema,
        vec![json!({"status":1,"data_file":{
            "content":0,"file_format":"PARQUET","file_path":"0",
            "record_count":batch.num_rows(),"file_size_in_bytes":parquet_bytes.len(),
            "partition":{}}})],
    );
    let list_bytes = avro(
        list_schema,
        vec![json!({
            "manifest_path":"m0","manifest_length":manifest_bytes.len(),
            "partition_spec_id":0,"content":0,"sequence_number":1,"added_snapshot_id":10})],
    );
    let session = new_scan_session();
    let make_plan = || -> VortexResult<Arc<Plan>> {
        let mut selected = TableMetadata::parse(table_json)?.select(SnapshotSelector::Current)?;
        let manifests = selected
            .manifests(&list_bytes)?
            .into_iter()
            .map(|m| m.decode(&manifest_bytes))
            .collect::<VortexResult<_>>()?;
        scandal_iceberg::plan_with_formats(
            selected,
            manifests,
            |p| Ok(p.parse().unwrap()),
            &session,
            &scandal::format::Formats::new().file(scandal_parquet::Parquet),
        )
    };
    let objects = [parquet_bytes];

    let run_filter = |filter: Expression| -> VortexResult<(Vec<i64>, Vec<std::ops::Range<u64>>)> {
        let plan = make_plan()?;
        let query = Query {
            rows: None,
            filter: Some(filter.bind(plan.dtype())?),
            emit: scandal::fields::Path::project(plan.dtype(), vec![FieldOrdinal(0).into()])?,
            ordered: true,
            wanted: Wanted::All,
        };
        let mut spans = Vec::new();
        let answer = image::scan(plan, query, &session, Default::default(), |_, span| {
            spans.push(span.clone());
            Ok(ByteBuffer::copy_from(
                &objects[0][span.start as usize..span.end as usize],
            ))
        })?;
        let mut ctx = session.create_execution_ctx();
        let target = Field::new(
            "",
            DataType::Struct(vec![Field::new("x", DataType::Int64, false)].into()),
            false,
        );
        let mut got = Vec::new();
        for b in answer.batches {
            let arr = b.array.execute_arrow(Some(&target), &mut ctx)?;
            let st = arr.as_any().downcast_ref::<StructArray>().unwrap();
            got.extend(
                st.column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied(),
            );
        }
        Ok((got, spans))
    };

    let group_span = |g: usize, col_idx: usize| -> std::ops::Range<u64> {
        let (start, len) = meta.row_group(g).column(col_idx).byte_range();
        start..start + len
    };
    let overlaps = |spans: &[std::ops::Range<u64>], r: std::ops::Range<u64>| {
        spans.iter().any(|s| s.start < r.end && r.start < s.end)
    };

    // 1. Widened int -> long skips all 4 row groups from the footer alone (1 read = footer only)
    // when out of range, and reads only matching group 3 (skipping groups 0..3) when selective.
    let (got, spans) = run_filter(gt(col("x"), lit(1000_i64)))?;
    assert!(got.is_empty());
    assert_eq!(spans.len(), 1);
    for g in 0..4 {
        assert!(!overlaps(&spans, group_span(g, 0)));
    }

    let (got, spans) = run_filter(gt(col("x"), lit(250_i64)))?;
    let expected: Vec<i64> = x_vals
        .iter()
        .map(|&v| i64::from(v))
        .filter(|&v| v > 250)
        .collect();
    assert_eq!(got, expected);
    assert_eq!(spans.len(), 2);
    for g in 0..3 {
        assert!(!overlaps(&spans, group_span(g, 0)));
    }
    assert!(overlaps(&spans, group_span(3, 0)));

    // 2. Widened decimal(9, 2) -> decimal(18, 2) skips groups 0..3 and keeps null counts.
    let dec_bound = Scalar::decimal(
        DecimalValue::I128(75_075),
        DecimalDType::new(18, 2),
        Nullability::Nullable,
    );
    let (got, spans) = run_filter(gt(col("d"), lit(dec_bound)))?;
    let expected: Vec<i64> = x_vals
        .iter()
        .zip(&d_vals)
        .filter(|(_, d)| d.is_some_and(|v| v > 75_075))
        .map(|(&x, _)| i64::from(x))
        .collect();
    assert_eq!(got, expected);
    for g in 0..3 {
        assert!(!overlaps(&spans, group_span(g, 0)));
        assert!(!overlaps(&spans, group_span(g, 2)));
    }
    assert!(overlaps(&spans, group_span(3, 0)));
    assert!(overlaps(&spans, group_span(3, 2)));

    // Null-count preservation on widened decimal: IS NULL skips groups 0..3 (null_count == 0).
    let (got, spans) = run_filter(not(is_not_null(col("d"))))?;
    assert_eq!(got, vec![301]);
    for g in 0..3 {
        assert!(!overlaps(&spans, group_span(g, 0)));
        assert!(!overlaps(&spans, group_span(g, 2)));
    }
    assert!(overlaps(&spans, group_span(3, 0)));
    assert!(overlaps(&spans, group_span(3, 2)));

    // 3. Widened float -> double:
    // - Total-order `f == +0.0` MUST NOT skip group 1 (whose physical max is -0.0, widened upper bound +0.0),
    //   and MUST NOT falsely accept rows from -0.0; group 2 has NaN (dropped bounds) so it is inspected too,
    //   while groups 0 and 3 are skipped!
    let pos_zero = compare_with_mode(
        CompareOperator::Eq,
        CompareMode::TOTAL_ORDER,
        col("f"),
        lit(0.0_f64),
    );
    let (got, spans) = run_filter(pos_zero)?;
    assert!(got.is_empty());
    assert!(!overlaps(&spans, group_span(0, 1)));
    assert!(overlaps(&spans, group_span(1, 1)));
    assert!(overlaps(&spans, group_span(2, 1)));
    assert!(!overlaps(&spans, group_span(3, 1)));
    for g in 0..4 {
        assert!(!overlaps(&spans, group_span(g, 0)));
    }

    let neg_zero = compare_with_mode(
        CompareOperator::Eq,
        CompareMode::TOTAL_ORDER,
        col("f"),
        lit(-0.0_f64),
    );
    let (got, spans) = run_filter(neg_zero)?;
    assert_eq!(got, vec![100]);
    assert!(!overlaps(&spans, group_span(0, 1)));
    assert!(overlaps(&spans, group_span(1, 1)));
    assert!(overlaps(&spans, group_span(2, 1)));
    assert!(!overlaps(&spans, group_span(3, 1)));

    // Total-order `f > 100.0` matches the NaN row in group 2 (must not be pruned!) while pruning groups 0, 1, 3.
    let gt_hundred = compare_with_mode(
        CompareOperator::Gt,
        CompareMode::TOTAL_ORDER,
        col("f"),
        lit(100.0_f64),
    );
    let (got, spans) = run_filter(gt_hundred)?;
    assert_eq!(got, vec![200]);
    for g in [0, 1, 3] {
        assert!(!overlaps(&spans, group_span(g, 0)));
        assert!(!overlaps(&spans, group_span(g, 1)));
    }
    assert!(overlaps(&spans, group_span(2, 0)));
    assert!(overlaps(&spans, group_span(2, 1)));

    // Null-count preservation on widened float: IS NULL skips groups 0, 1, 2 (null_count == 0).
    let (got, spans) = run_filter(not(is_not_null(col("f"))))?;
    assert_eq!(got, vec![300]);
    for g in 0..3 {
        assert!(!overlaps(&spans, group_span(g, 0)));
        assert!(!overlaps(&spans, group_span(g, 1)));
    }
    assert!(overlaps(&spans, group_span(3, 0)));
    assert!(overlaps(&spans, group_span(3, 1)));

    // 4. Nullability widening on truncated string (`required` -> `optional`, max truncated to 4 bytes
    // and rounded up to `"grp1"`, `"grp2"`, `"grp3"`, `"grp4"`):
    // Directional bounds still prune groups 0..3 while `max_exact` stays false so `"grp3_payload_0005"` is not missed!
    let (got, spans) = run_filter(gt(col("s"), lit("grp3_payload_0005")))?;
    assert_eq!(got, vec![306, 307]);
    for g in 0..3 {
        assert!(!overlaps(&spans, group_span(g, 3)));
    }
    assert!(overlaps(&spans, group_span(3, 3)));
    Ok(())
}

#[test]
#[ignore = "1 GB position-delete work comparison"]
fn position_work() -> VortexResult<()> {
    let mut table = Table::default();
    table.data(&[(0, None, 0, 1)], 1, false, false, false);
    let mut field = Field::new("old", DataType::Int64, false);
    field
        .metadata_mut()
        .insert("PARQUET:field_id", "1".to_owned());
    let schema = Arc::new(arrow_schema::Schema::new(vec![field]));
    let props = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_max_row_group_row_count(Some(125000))
        .build();
    let mut writer = ArrowWriter::try_new(vec![], schema.clone(), Some(props)).unwrap();
    for g in 0..1000 {
        let values = Int64Array::from_iter_values(g * 125000..(g + 1) * 125000);
        writer
            .write(&RecordBatch::try_new(schema.clone(), vec![Arc::new(values)]).unwrap())
            .unwrap();
    }
    table.objects[0] = writer.into_inner().unwrap();
    table.data[0]["data_file"]["record_count"] = json!(125000000);
    table.data[0]["data_file"]["file_size_in_bytes"] = json!(table.objects[0].len());
    table.position_groups(
        1,
        Some(0),
        &(0..1250000).map(|i| (0, i * 100)).collect::<Vec<_>>(),
        1250000,
    );
    eprintln!(
        "data={} delete={}",
        table.objects[0].len(),
        table.objects[1].len()
    );
    let cpu = || {
        std::fs::read_to_string("/proc/thread-self/schedstat")
            .unwrap()
            .split_whitespace()
            .next()
            .unwrap()
            .parse::<u64>()
            .unwrap()
    };
    for _ in 0..3 {
        for n in [125000i64, 125000000] {
            let start = cpu();
            let out = drive(
                &table,
                (n == 125000).then(|| lt(col("x"), lit(n))),
                false,
                true,
            )?;
            let elapsed = cpu() - start;
            assert_eq!(out.count, n as usize * 99 / 100);
            eprintln!(
                "n={n} cpu={elapsed} reads={:?} bytes={} peak={}",
                out.reads.iter().map(Vec::len).collect::<Vec<_>>(),
                out.bytes,
                out.peak
            );
        }
    }
    Ok(())
}

fn gather(table: &Table, positions: Vec<u64>) -> VortexResult<(Vec<u32>, Vec<usize>)> {
    let session = new_scan_session();
    let mut config = Config::new(session.clone());
    config.memory = 64 << 10;
    let g = Gather::open(table.plan(&session)?, vec![0], config)?;
    g.announce(0, positions.into())?;
    g.end();
    let mut reads = vec![0; table.objects.len()];
    loop {
        let mut progress = g.turn()?;
        while let Some(read) = g.next_read(0) {
            let span = read.span();
            let id = span.object as usize;
            let start = span.offset as usize;
            reads[id] += 1;
            let data = &table.objects[id][start..start + span.len as usize];
            read.complete(0, Ok(ByteBuffer::copy_from(data)));
            progress = true;
        }
        if let Poll::Ready(Some(batch)) = g.pop()? {
            return Ok((batch.missing().to_vec(), reads));
        }
        assert!(progress, "stalled gather");
    }
}

#[test]
fn position_file_shared_by_a_thousand_files() -> VortexResult<()> {
    let mut table = Table::default();
    for i in 0..1000 {
        table.data(
            &[(i, None, 13, 1), (i + 1, None, 13, 1)],
            2,
            false,
            false,
            false,
        );
    }
    let mut deletes = (0..1000).map(|i| (i, 1)).collect::<Vec<_>>();
    deletes.sort_by_key(|(i, _)| i.to_string());
    let shared = table.position_groups(1, None, &deletes, 1000);
    let out = scan(&table, None, false)?;
    assert_eq!(out.count, 1000);
    assert_eq!(out.reads[shared].len(), 1);
    let positions = (0..1000)
        .flat_map(|i| {
            let start = i * Directory::STRIDE;
            [start + 1, start, start + 1]
        })
        .collect();
    let (missing, reads) = gather(&table, positions)?;
    assert_eq!(
        missing,
        (0..3000).filter(|i| i % 3 != 1).collect::<Vec<_>>()
    );
    assert_eq!(reads[shared], 1);
    Ok(())
}

#[test]
fn position_many_sources_for_one_file() -> VortexResult<()> {
    let mut table = Table::default();
    table.data(
        &(0..64).map(|i| (i, None, 13, 1)).collect::<Vec<_>>(),
        4,
        false,
        false,
        false,
    );
    for i in 0..32 {
        table.positions(1, Some(0), &[(0, 0), (0, 2 * i), (0, 2 * i)]);
    }
    let out = scan(&table, None, true)?;
    assert_eq!(
        out.rows.iter().map(|r| r.0).collect::<Vec<_>>(),
        (1..64).step_by(2).collect::<Vec<_>>()
    );
    let (missing, reads) = gather(&table, (0..64).rev().collect())?;
    assert_eq!(missing, (1..64).step_by(2).collect::<Vec<_>>());
    assert!(reads.iter().all(|&n| n == 1));
    Ok(())
}

#[test]
fn position_page_required_only_for_live_addresses() -> VortexResult<()> {
    let mut table = Table::default();
    let rows = (0..120_000).map(|i| (i, None, 13, 1)).collect::<Vec<_>>();
    table.data(&rows, 10_000, false, false, false);
    let deletes = (0..60_000).map(|i| (0, 2 * i)).collect::<Vec<_>>();
    let id = table.position_groups(1, Some(0), &deletes, 60_000);
    let bytes = &mut table.objects[id];
    let meta = ParquetMetaDataReader::new()
        .parse_and_finish(&ByteBuffer::copy_from(&*bytes).into_bytes())
        .unwrap();
    let at = meta.row_group(0).column(1).data_page_offset() as usize;
    bytes[at..at + 16].fill(0);
    let none = scan(&table, Some(lt(col("x"), lit(-1_i64))), false)?;
    assert!(none.reads[id].is_empty());
    let last = scan(&table, Some(gt(col("x"), lit(109_999_i64))), false)?;
    assert_eq!(last.count, 5000);
    assert_eq!(gather(&table, vec![119_999, 119_998])?.0, [1]);
    assert!(scan(&table, None, false).is_err());
    assert!(gather(&table, vec![0]).is_err());
    Ok(())
}

#[test]
fn count_star_over_deletes_uses_puffin_manifest_counts_without_io() -> VortexResult<()> {
    let session = new_scan_session();
    let mut table = Table::default();
    // File 0: 10 rows (part=1, x in 10..20), partial Puffin DV deleting 3 rows -> 7 live.
    let f0 = table.data(
        &(10..20)
            .map(|x| (x, Some(x as i32), 13, 1))
            .collect::<Vec<_>>(),
        5,
        false,
        false,
        true,
    );
    let dv0 = table.vector(f0, 1, &[1, 4, 8]);
    // File 1: 8 rows (part=1, x in 20..28), all 8 rows deleted via Puffin DV -> 0 live.
    let f1 = table.data(
        &(20..28).map(|x| (x, None, 13, 1)).collect::<Vec<_>>(),
        4,
        false,
        false,
        true,
    );
    let dv1 = table.vector(f1, 1, &(0..8).collect::<Vec<_>>());
    // File 2: 6 rows (part=1, x in 30..36), none deleted -> 6 live.
    let f2 = table.data(
        &(30..36).map(|x| (x, Some(1), 13, 1)).collect::<Vec<_>>(),
        6,
        false,
        false,
        true,
    );

    // Compare COUNT(*) against a full scan that reads the deletes when partial.
    let full = scan(&table, None, false)?;
    assert_eq!(full.count, 13);
    assert_eq!(full.reads[dv0].len(), 1);
    let (states, reads) = image::reduce(
        table.plan(&session)?,
        &session,
        &table.objects,
        object,
        vec![AggRequest::row_count()],
        None,
    );
    assert_eq!(states, vec![13u64.into()]);
    assert_eq!(
        reads,
        vec![0; table.objects.len()],
        "expected 0 reads on data and Puffin DVs"
    );
    assert_eq!(
        (reads[f0], reads[dv0], reads[f1], reads[dv1], reads[f2]),
        (0, 0, 0, 0, 0)
    );

    // Add File 3 (part=2, x in 0..10) with two overlapping v2 Parquet position-delete sources
    // (row 2 deleted in both: 10 - |{0,2} U {2,5,9}| = 6 live rows).
    let f3 = table.data(
        &(0..10)
            .map(|x| (x, if x % 2 == 0 { Some(7) } else { None }, 13, 2))
            .collect::<Vec<_>>(),
        5,
        false,
        false,
        true,
    );
    let pos_a = table.positions(2, Some(f3), &[(f3, 0), (f3, 2)]);
    let pos_b = table.positions(2, Some(f3), &[(f3, 2), (f3, 5), (f3, 9)]);

    // Only the two overlapping masks need reads. The manifest gives the
    // physical extent of f3 and the format guarantees dense positions.
    let full_all = scan(&table, None, false)?;
    assert_eq!(full_all.count, 19);
    let (states, reads) = image::reduce(
        table.plan(&session)?,
        &session,
        &table.objects,
        object,
        vec![AggRequest::row_count()],
        None,
    );
    assert_eq!(states, vec![19u64.into()]);
    let mut expected = vec![0; table.objects.len()];
    expected[pos_a] = 1;
    expected[pos_b] = 1;
    assert_eq!(reads, expected);

    // COUNT(nullable_col `y`) must go the normal way and match row-by-row counting.
    let plan = table.plan(&session)?;
    let count_y = AggRequest::top_field(
        plan.dtype(),
        FieldOrdinal(1),
        vortex_array::aggregate_fn::fns::count::Count.bind(Default::default()),
    )?;
    let (states, reads) =
        image::reduce(plan, &session, &table.objects, object, vec![count_y], None);
    let projected = scan(&table, None, true)?;
    let expected_y = projected.rows.iter().filter(|r| r.1.is_some()).count() as u64;
    assert_eq!(states, vec![expected_y.into()]);
    assert_eq!(reads[dv0], 1);
    assert!(reads[f0] > 0 && reads[f2] > 0 && reads[f3] > 0);

    // Invalid recorded Puffin DV count (negative or > data.row_count) is rejected as an error, never a wrong answer.
    for bad_count in [-1_i64, 100_i64] {
        let mut corrupt = Table::default();
        corrupt.data(
            &[(1, None, 13, 1), (2, None, 13, 1)],
            2,
            false,
            false,
            false,
        );
        corrupt.vector(0, 1, &[0]);
        corrupt.deletes[0]["data_file"]["record_count"] = json!(bad_count);
        assert!(
            corrupt.plan(&session).is_err(),
            "bad count {bad_count} must fail"
        );
    }
    Ok(())
}

#[test]
fn new_snapshot_reuses_the_physical_file_but_applies_its_own_deletes() -> VortexResult<()> {
    let mut table = Table::default();
    let data = table.data(&[(1, None, 13, 1), (2, None, 13, 1)], 2, true, true, false);
    let store = scandal::values::Store::new(1 << 20);
    let run = |table: &Table, id| {
        let session = new_scan_session();
        run_plan(
            table,
            table.snapshot(&session, id)?,
            session,
            None,
            true,
            false,
            Some(store.clone()),
        )
    };
    let first = run(&table, 10)?;
    assert_eq!(first.rows, [(1, None, 13, 1), (2, None, 13, 1)]);
    assert_eq!(first.reads[data].len(), 1);
    let pos = table.positions(1, Some(data), &[(data, 0)]);
    let next = run(&table, 11)?;
    assert_eq!(next.rows, [(2, None, 13, 1)]);
    assert!(next.reads[data].is_empty());
    assert_eq!(next.reads[pos].len(), 1);
    Ok(())
}

#[test]
fn repeated_delete_files_do_not_read_the_pages_or_bitmap_again() -> VortexResult<()> {
    for bitmap in [false, true] {
        let mut table = Table::default();
        let rows = (0..120_000).map(|i| (i, None, 13, 1)).collect::<Vec<_>>();
        let data = table.data(&rows, 10_000, false, false, false);
        let id = if bitmap {
            table.vector(data, 1, &[0, 2, 4])
        } else {
            let deleted = (0..60_000).map(|i| (data, 2 * i)).collect::<Vec<_>>();
            table.position_groups(1, Some(data), &deleted, deleted.len())
        };
        let store = scandal::values::Store::new(1 << 24);
        let run = || {
            let session = new_scan_session();
            run_plan(
                &table,
                table.plan(&session)?,
                session,
                None,
                false,
                false,
                Some(store.clone()),
            )
        };
        let cold = run()?;
        let warm = run()?;
        assert_eq!(cold.count, if bitmap { 119_997 } else { 60_000 });
        assert_eq!(cold.count, warm.count);
        assert!(cold.reads[id].len() > usize::from(!bitmap));
        assert!(warm.reads[id].is_empty(), "{:?}", warm.reads[id]);
        eprintln!(
            "bitmap {bitmap}, delete reads {} to 0",
            cold.reads[id].len()
        );
    }
    Ok(())
}

#[test]
fn address_prunes_before_manifest_reads() -> VortexResult<()> {
    let session = new_scan_session();
    let metadata = include_str!("data/address/metadata/v2.metadata.json");
    let list = include_bytes!("data/address/metadata/list");
    // The manifest summary is [7, 7]. For the bucket case, the Iceberg
    // reference hash of int 34 is 2017239379, or 7 modulo 36.
    for (transform, inside, outside) in [
        ("identity", 7, 8),
        ("truncate[7]", 13, 14),
        ("bucket[36]", 34, 0),
    ] {
        let json = metadata.replace("identity", transform);
        let root = scandal_iceberg::open::metadata(
            "v2.metadata.json",
            json.len() as u64,
            Default::default(),
            &session,
        )?;
        let table = scandal::seam::Load::new(&root, &session, &[]).run(
            |_| Ok(ByteBuffer::copy_from(json.as_bytes())),
            || unreachable!(),
        )?;
        for (part, expected) in [(outside, 0), (inside, 2)] {
            let filter = eq(col("part"), lit(part)).bind(&table.dtype)?;
            let cell = table.manifests_with_link(
                list.len() as u64,
                Some(&filter),
                &session,
                Default::default(),
                scandal::format::Formats::new().file(scandal_parquet::Parquet),
            )?;
            let manifests = scandal::seam::Load::new(&cell, &session, &[])
                .run(|_| Ok(ByteBuffer::copy_from(list)), || unreachable!())?;
            let mut load = scandal::seam::Load::new(&manifests.directory, &session, &[]);
            let _ = load.step()?;
            let reads = std::iter::from_fn(|| load.next_read()).collect::<Vec<_>>();
            assert_eq!(reads.len(), expected, "{transform} {part}");
        }
    }
    Ok(())
}

#[test]
fn bucket_rejects_before_footers() -> VortexResult<()> {
    let mut table = Table {
        bucket: true,
        ..Default::default()
    };
    let bucket = |x: i64| {
        let h = murmur3::murmur3_32(&mut &x.to_le_bytes()[..], 0).unwrap();
        ((h & 0x7fff_ffff) % 37) as i32
    };
    for x in 0..10 {
        table.data(&[(x, None, 13, bucket(x))], 1, false, false, false);
        table.data[x as usize]["data_file"]["lower_bounds"] = json!([]);
    }
    let keys = Scalar::list(
        Scalar::from(6_i64).dtype().clone(),
        vec![6_i64.into(), 8_i64.into()],
        Nullability::NonNullable,
    );
    let filter = vortex_functions::expr::in_list(col("x"), lit(keys));
    let matches = scan(&table, Some(filter), true)?;
    assert_eq!(matches.count, 2);
    for x in 0..10 {
        let expected = [bucket(6), bucket(8)].contains(&bucket(x));
        assert_eq!(!matches.reads[x as usize].is_empty(), expected);
    }
    let out = scan(&table, Some(eq(col("x"), lit(6_i64))), true)?;
    assert_eq!(out.count, 1);
    for x in 0..10 {
        assert_eq!(out.reads[x as usize].is_empty(), bucket(x) != bucket(6));
    }
    Ok(())
}

#[test]
fn nested_parquet_evolution_follows_ids_and_defaults() -> VortexResult<()> {
    let session = new_scan_session();
    let mut meta: serde_json::Value = serde_json::from_slice(common::TABLE).unwrap();
    meta["schemas"][0]["fields"][0] = json!({"id":1,"name":"x","required":false,"type":{"type":"struct","fields":[
        {"id":5,"name":"renamed","type":"long","required":true},
        {"id":6,"name":"a","type":"int","required":false},
        {"id":8,"name":"new","type":"long","required":true,"initial-default":42}
    ]}});
    meta["schemas"][0]["fields"][1] = json!({"id":2,"name":"items","required":false,"type":{
        "type":"list","element-id":9,"element-required":false,"element":{"type":"struct","fields":[
            {"id":10,"name":"amount","type":"long","required":true},
            {"id":11,"name":"added","type":"int","required":true,"initial-default":17}
        ]}
    }});
    let mut leaf = Field::new("old", DataType::Int32, false);
    leaf.metadata_mut()
        .insert("PARQUET:field_id", "10".to_string());
    let values = StructArray::try_new(
        vec![leaf].into(),
        vec![Arc::new(Int32Array::from(vec![3, 4]))],
        Some(vec![true, false].into()),
    )?;
    let mut element = Field::new("item", values.data_type().clone(), true);
    element
        .metadata_mut()
        .insert("PARQUET:field_id", "9".to_string());
    let offsets = ListArray::from_iter_primitive::<Int32Type, _, _>([
        Some(vec![Some(3), Some(4)]),
        Some(vec![]),
    ]);
    let list = Arc::new(ListArray::try_new(
        Arc::new(element),
        offsets.offsets().clone(),
        Arc::new(values),
        None,
    )?);
    meta["properties"]["schema.name-mapping.default"] = json!(
        json!([
            {"field-id":1,"names":["old"],"fields":[
                {"field-id":5,"names":["b"]},{"field-id":6,"names":["a"]}
            ]}
        ])
        .to_string()
    );
    let mut table = Table::default();
    table.data(
        &[(1, None, 13, 2), (2, None, 13, 2)],
        2,
        false,
        false,
        false,
    );
    table.data[0]["data_file"]["lower_bounds"] = json!([{"key":5,"value":1i32.to_le_bytes()}]);
    for ids in [[5, 6], [6, 5], [5, 7], [0, 0], [6, 0], [5, 5]] {
        let children = ["a", "b"]
            .into_iter()
            .zip(ids)
            .map(|(name, id)| {
                let mut field = Field::new(name, DataType::Int32, false);
                if id != 0 {
                    field
                        .metadata_mut()
                        .insert("PARQUET:field_id", id.to_string());
                }
                field
            })
            .collect::<Vec<_>>();
        let array = StructArray::try_new(
            children.into(),
            vec![
                Arc::new(Int32Array::from(vec![100, 200])),
                Arc::new(Int32Array::from(vec![1, 2])),
            ],
            Some(vec![true, false].into()),
        )?;
        table.objects[0] = common::parquet(
            vec![
                ("before", Some(1), Arc::new(array)),
                ("stored_items", Some(2), list.clone()),
            ],
            2,
            false,
        );
        table.data[0]["data_file"]["file_size_in_bytes"] = json!(table.objects[0].len());
        let plan = table.with_metadata(&session, 10, meta.clone())?;
        let query = Query {
            rows: None,
            filter: None,
            emit: scandal::fields::Path::project(
                plan.dtype(),
                vec![FieldOrdinal(0).into(), FieldOrdinal(1).into()],
            )?,
            ordered: true,
            wanted: Wanted::All,
        };
        let excluded = Query {
            emit: query.emit.clone(),
            filter: Some(
                lt(vortex_expr::get_item("renamed", col("x")), lit(0i64)).bind(plan.dtype())?,
            ),
            rows: None,
            ordered: true,
            wanted: Wanted::All,
        };
        let result = image::scan(
            plan.clone(),
            excluded,
            &session,
            Default::default(),
            |_, _| panic!("manifest excludes file"),
        )?;
        assert!(result.batches.is_empty());
        let out = image::scan(plan, query, &session, Default::default(), |_, span| {
            Ok(ByteBuffer::copy_from(
                &table.objects[0][span.start as usize..span.end as usize],
            ))
        });
        if ids == [5, 5] {
            assert!(out.is_err_and(|e| e.to_string().contains("duplicate physical field ID")));
            continue;
        }
        let mut rows = vec![];
        let mut ctx = session.create_execution_ctx();
        for batch in out?.batches {
            for i in 0..batch.array.len() {
                let root = batch.array.execute_scalar(i, &mut ctx)?;
                let items = root
                    .as_struct()
                    .field("items")
                    .unwrap()
                    .as_list()
                    .elements()
                    .unwrap();
                if rows.is_empty() {
                    assert_eq!(
                        items[0].as_struct().field("amount"),
                        Some(Scalar::from(3i64))
                    );
                    assert_eq!(
                        items[0].as_struct().field("added"),
                        Some(Scalar::from(17i32))
                    );
                    assert!(items[1].is_null());
                } else {
                    assert!(items.is_empty())
                }
                rows.push(root.as_struct().field("x").unwrap());
            }
        }
        assert_eq!(rows.len(), 2);
        assert!(rows[1].is_null());
        let row = rows[0].as_struct();
        let expected = if ids[0] == 5 { 100 } else { 1 };
        assert_eq!(row.field("renamed"), Some(Scalar::from(expected as i64)));
        assert_eq!(row.field("new"), Some(Scalar::from(42i64)));
        let second = row.field("a").unwrap().as_primitive().typed_value::<i32>();
        assert_eq!(
            second,
            match ids {
                [5, 7] => None,
                [5, 6] => Some(1),
                _ => Some(100),
            }
        );
    }
    Ok(())
}
