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
//! Random tables and queries against DuckDB, which writes the files and exports what it reads from
//! them. Needs the DuckDB CLI: `$DUCKDB_BIN`, or `duckdb` on the path.

use std::collections::BTreeSet;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, StructArray};
use arrow_schema::{DataType, Field};
use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use scandal::plan::FieldOrdinal;
use scandal::plan::{Cell, Object, Plan, Shape, Span};
use scandal::scan::{Config, Progress, Query, Scan, Stats, Wanted};
use scandal::seam::Load;
use scandal::values::Store;
use scandal_duckdb_format::DuckDbChecksum;
use scandal_vortex_kernels::fields::apply_bound_rebound;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::decimal::DecimalArrayExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{BoolArray, DecimalArray, StructArray as VortexStruct, VarBinViewArray};
use vortex_array::{IntoArray, VortexSessionExecute};
use vortex_arrow::{ArrowSessionExt, ExecuteArrowExt};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;
use vortex_expr::{
    Expression, and, col, eq, gt, gt_eq, is_not_null, lit, lt, lt_eq, not, not_eq, or,
};
use vortex_session::VortexSession;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let z = (self.0 ^ (self.0 >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        let z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
    fn pick<T: Clone>(&mut self, of: &[T]) -> T {
        of[self.below(of.len())].clone()
    }
}

fn duckdb(path: &Path, sql: &str) {
    let bin = std::env::var("DUCKDB_BIN").unwrap_or_else(|_| "duckdb".into());
    let out = Command::new(&bin)
        .arg("-bail")
        .args(["-c", sql])
        .current_dir(path)
        .output();
    let out = out.unwrap_or_else(|e| panic!("cannot run {bin}: {e}"));
    assert!(
        out.status.success(),
        "{sql}\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

/// An SQL type and a value for row `i`.
fn column(rng: &mut Rng) -> (&'static str, String) {
    let (a, b, c) = (rng.below(1 << 20), rng.below(1 << 20), rng.below(1 << 20));
    let distinct = rng.pick(&[1, 5, 300, 100_000]);
    let noise = format!("CAST(hash(i + {a}) % {distinct} AS BIGINT)");
    let v = rng.pick(&[
        noise.clone(),
        format!("(i // 10 + {noise} % 3)"),
        format!("(i // 700 + {a})"),
    ]);
    let odd = |then: &str| {
        format!(
            "CASE hash(i + {b}) % 40 WHEN 1 THEN 'nan'::DOUBLE WHEN 2 THEN -0.0::DOUBLE WHEN 3 THEN '-inf'::DOUBLE ELSE {then} END"
        )
    };
    let (dtype, value) = match rng.below(20) {
        0 => ("BOOLEAN", format!("{v} % 3 = 0")),
        1 => ("TINYINT", format!("{v} % 100 - 50")),
        2 => ("SMALLINT", format!("{v} % 30000 - 90")),
        3 => ("INTEGER", format!("{v} - 7")),
        4 => ("BIGINT", format!("{v} * 1000003")),
        5 => ("UTINYINT", format!("{v} % 250")),
        6 => ("USMALLINT", format!("{v} % 60000")),
        7 => ("UINTEGER", v),
        8 => ("UBIGINT", v),
        9 => ("REAL", odd(&format!("{v} * 0.25"))),
        10 => ("DOUBLE", odd(&format!("{v} * 0.01"))),
        11 => ("DOUBLE", format!("{v} / 7.0::DOUBLE")),
        12 => ("DECIMAL(4,2)", format!("({v} % 9000 - 40) * 0.01")),
        13 => ("DECIMAL(9,2)", format!("({v} - 40) * 0.01")),
        14 => ("DECIMAL(18,4)", format!("({v} - 40) * 0.0001")),
        15 => ("DECIMAL(30,6)", format!("({v} - 40) * 0.000001")),
        16 => (
            "DATE",
            format!("DATE '1992-01-01' + CAST({v} % 90000 AS INTEGER)"),
        ),
        17 => ("TIMESTAMP", format!("make_timestamp({v} * 1000001)")),
        18 => ("BLOB", format!("encode('b' || {v})")),
        // Some are too long for a statistic, a few for a block.
        _ => {
            let long = rng.pick(&[0, 0, 3, 50]);
            let long = format!(
                "CASE WHEN hash(i + {b}) % 100 < {long} THEN repeat(chr(CAST(97 + {v} % 7 AS INTEGER)), CAST(4000 + hash(i) % {} AS INTEGER)) ELSE '' END",
                rng.pick(&[200, 40_000])
            );
            let short = rng.pick(&[
                format!("printf('%06d', {v})"),
                format!("CASE WHEN {v} % 7 = 0 THEN repeat('é', 30) ELSE '' END || {v}"),
            ]);
            (
                "VARCHAR",
                if rng.below(3) == 0 {
                    format!("{long} || {short}")
                } else {
                    short
                },
            )
        }
    };
    let nulls = rng.pick(&[0, 0, 1, 50, 97, 100]);
    let value = match rng.below(4) {
        // Whole vectors and row groups of nulls.
        0 => format!("CASE WHEN (i // 3000) % 3 = 1 THEN NULL ELSE {value} END"),
        _ if nulls > 0 => {
            format!("CASE WHEN hash(i + {c}) % 100 < {nulls} THEN NULL ELSE {value} END")
        }
        _ => value,
    };
    (dtype, value)
}

/// A database with table `t`, and what DuckDB reads from it. Its Parquet dictionaries do not tell the
/// zeros apart.
fn write(rng: &mut Rng, dir: &Path) -> (Bytes, Bytes, String) {
    let rows = rng.pick(&[1, 3000, 9000, 20_000]);
    let columns: Vec<_> = (0..1 + rng.below(4)).map(|_| column(rng)).collect();
    let types: Vec<_> = columns
        .iter()
        .enumerate()
        .map(|(c, (dtype, _))| format!("c{c} {dtype}"))
        .collect();
    let values: Vec<_> = columns
        .iter()
        .map(|(dtype, value)| format!("CAST({value} AS {dtype})"))
        .collect();
    let version = rng.pick(&["v1.0.0", "v1.2.0", "v1.5.0"]);
    let (block, group) = (
        rng.pick(&[16_384, 16_384, 262_144]),
        rng.pick(&[2048, 6144, 122_880]),
    );
    let force = rng.pick(&[
        "auto",
        "auto",
        "auto",
        "uncompressed",
        "rle",
        "bitpacking",
        "dictionary",
        "fsst",
        "alp",
        "alprd",
        "roaring",
        "dict_fsst",
        "zstd",
    ]);
    let delete = match rng.below(4) {
        0 => format!(
            "DELETE FROM f.t WHERE hash(rowid + 5) % 100 < {};",
            rng.pick(&[1, 40])
        ),
        1 => format!(
            "DELETE FROM f.t WHERE rowid BETWEEN {} AND {};",
            rng.below(rows),
            rng.below(rows)
        ),
        _ => String::new(),
    };
    let sql = format!(
        "SET threads = 1; SET force_compression = '{force}';
         ATTACH 'f.duckdb' AS f (STORAGE_VERSION '{version}', BLOCK_SIZE {block}, ROW_GROUP_SIZE {group});
         CREATE TABLE f.other AS SELECT i, i || 'x' AS s FROM range(5000) t(i);
         CREATE TABLE f.t ({}); INSERT INTO f.t SELECT {} FROM range({rows}) t(i);
         CHECKPOINT f; {delete} CHECKPOINT f;
         COPY (SELECT * FROM f.t) TO 'f.parquet' (DICTIONARY_SIZE_LIMIT 1); DETACH f;",
        types.join(", "),
        values.join(", ")
    );
    for file in ["f.duckdb", "f.parquet"] {
        drop(std::fs::remove_file(dir.join(file)));
    }
    duckdb(dir, &sql);
    let read = |file| Bytes::from(std::fs::read(dir.join(file)).unwrap());
    (read("f.duckdb"), read("f.parquet"), sql)
}

fn predicate(
    rng: &mut Rng,
    table: &vortex_array::ArrayRef,
    session: &VortexSession,
    depth: usize,
) -> Expression {
    if depth > 0 && rng.below(3) > 0 {
        let sides = (
            predicate(rng, table, session, depth - 1),
            predicate(rng, table, session, depth - 1),
        );
        return if rng.below(3) == 0 {
            or(sides.0, sides.1)
        } else {
            and(sides.0, sides.1)
        };
    }
    let mut ctx = session.create_execution_ctx();
    let columns = table.clone().execute::<VortexStruct>(&mut ctx).unwrap();
    let name = rng.pick(columns.dtype().as_struct_fields().names().as_ref());
    match rng.below(12) {
        0 => return not(is_not_null(col(name))),
        1 => return is_not_null(col(name)),
        _ => {}
    }
    let column = columns
        .project(std::slice::from_ref(&name))
        .unwrap()
        .into_array();
    let mut value = || {
        let row = column
            .execute_scalar(rng.below(column.len()), &mut ctx)
            .unwrap();
        row.as_struct()
            .field_by_idx(0)
            .filter(|value| !value.is_null())
    };
    let Some(value) = (0..20).find_map(|_| value()) else {
        return is_not_null(col(name));
    };
    let compare = rng.pick(&[eq as fn(_, _) -> _, not_eq, lt, lt_eq, gt, gt_eq]);
    compare(col(name), lit(value))
}

fn slice(file: &Bytes, span: Span) -> ByteBuffer {
    ByteBuffer::from(file.slice(span.offset as usize..span.offset as usize + span.len as usize))
}

struct Scanned {
    batches: Vec<vortex_array::ArrayRef>,
    stats: Stats,
    /// Bytes that were read again.
    twice: u64,
}

/// Runs to the end on one of two workers, with reads that complete in any order.
fn drive(rng: &mut Rng, scan: &Scan, file: &Bytes) -> VortexResult<Scanned> {
    let (mut worker, _unused) = (scan.worker(), scan.worker());
    let (mut batches, mut flying) = (vec![], vec![]);
    let (mut seen, mut read_bytes) = (BTreeSet::new(), 0);
    loop {
        let mut idle = false;
        let action = worker.step(|| 0)?;
        if flying.len() < 8
            && matches!(action, Progress::Continue | Progress::Idle)
            && let Some(read) = scan.next_read(0)
        {
            flying.push(read);
            continue;
        }
        match action {
            Progress::Output(batch) => batches.push(batch.array),

            Progress::Continue => {}
            Progress::Idle => idle = true,
            Progress::Done => {
                let twice = read_bytes - seen.len() as u64 * 4096;
                return Ok(Scanned {
                    batches,
                    stats: scan.stats(),
                    twice,
                });
            }
        }
        assert!(!idle || !flying.is_empty(), "idle with nothing in flight");
        while !flying.is_empty() && (idle || rng.below(3) == 0) {
            let read = flying.swap_remove(rng.below(flying.len()));
            let span = read.span();
            // Everything in the file is aligned to this.
            seen.extend((span.offset..span.offset + u64::from(span.len)).step_by(4096));
            read_bytes += u64::from(span.len);
            read.complete(0, Ok(slice(file, span)));
            idle = false;
        }
    }
}

/// The value of a cell, and the bytes read for it.
fn load<const R: bool>(
    cell: &Cell<Arc<Plan<R>>>,
    file: &Bytes,
    session: &VortexSession,
) -> VortexResult<(Arc<Plan<R>>, u64)> {
    let mut bytes = 0;
    let plan = scandal::seam::load(cell, session, |span| {
        bytes += u64::from(span.len);
        Ok(slice(file, span))
    })?;
    Ok((Arc::clone(&*plan), bytes))
}

fn scan(
    rng: &mut Rng,
    file: &Bytes,
    filter: Option<&Expression>,
    projection: &[usize],
    session: &VortexSession,
) -> VortexResult<Scanned> {
    let (plan, _) = load(&scandal_duckdb_format::open(0, "t", session), file, session)?;
    drain(rng, plan, file, filter, projection, session)
}

fn drain(
    rng: &mut Rng,
    plan: Arc<Plan>,
    file: &Bytes,
    filter: Option<&Expression>,
    projection: &[usize],
    session: &VortexSession,
) -> VortexResult<Scanned> {
    let query = Query {
        rows: None,
        filter: filter.map(|filter| filter.bind(plan.dtype())).transpose()?,
        emit: scandal::fields::Path::project(
            plan.dtype(),
            projection
                .iter()
                .map(|&field| FieldOrdinal(field).into())
                .collect(),
        )?,
        ordered: true,
        wanted: Wanted::All,
    };
    let objects = vec![Object {
        name: b"f.duckdb".to_vec(),
        revision: vec![],
    }];
    drive(
        rng,
        &Scan::open(
            plan,
            query,
            Config {
                objects: objects.into(),
                memory: 1 << 26,

                ..Config::new(session.clone())
            },
        )?,
        file,
    )
}

fn arrow(array: vortex_array::ArrayRef, session: &VortexSession) -> ArrayRef {
    let schema = session.arrow().to_arrow_schema(array.dtype()).unwrap();
    let target = Field::new("", DataType::Struct(schema.fields().clone()), false);
    array
        .execute_arrow(Some(&target), &mut session.create_execution_ctx())
        .unwrap()
}

fn oracle(file: Bytes, session: &VortexSession) -> Option<vortex_array::ArrayRef> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
    let rows = builder.metadata().file_metadata().num_rows() as usize;
    let schema = Arc::clone(builder.schema());
    let batches: Vec<_> = builder
        .with_batch_size(rows.max(1))
        .build()
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let whole = arrow_select::concat::concat_batches(&schema, &batches).unwrap();
    let target = Field::new("", DataType::Struct(schema.fields().clone()), false);
    (rows > 0).then(|| {
        session
            .arrow()
            .from_arrow_array(Arc::new(StructArray::from(whole)), &target)
            .unwrap()
    })
}

#[test]
fn zstd_blocks_are_not_uncompressed_string_overflows() {
    let dir = tempfile::tempdir().unwrap();
    let session = scandal::session::new_scan_session();
    // Seed 779 generated the ZSTD regression table before `"zstd"` was added to `force`.
    // First check that table, then check a multi-row-group, multi-segment table forced to ZSTD
    // with `PRAGMA force_compression = 'zstd'`, NULLs, empty strings, >1-block strings, deletes,
    // and selective vector reads.
    let mut seed_rng = Rng(779);
    let (seed_file, seed_exported, _) = write(&mut seed_rng, dir.path());
    let seed_expected = oracle(seed_exported, &session).unwrap();
    let seed_audited = scandal::audit::file(
        scandal_duckdb_format::open(0, "t", &session),
        &seed_file,
        &session,
    )
    .unwrap();
    assert_eq!(
        first_difference(
            &arrow(seed_audited, &session),
            &arrow(seed_expected, &session)
        ),
        None
    );

    let mut rng = Rng(779);
    let sql = "SET threads = 1; PRAGMA force_compression = 'zstd';
         ATTACH 'f.duckdb' AS f (STORAGE_VERSION 'v1.2.0', BLOCK_SIZE 16384, ROW_GROUP_SIZE 6144);
         CREATE TABLE f.t (
            k BIGINT,
            a VARCHAR,
            b BLOB
         );
         INSERT INTO f.t SELECT
            i,
            CASE
                WHEN i % 11 = 0 THEN NULL
                WHEN i % 13 = 0 THEN ''
                WHEN i % 1024 = 7 THEN md5(i::VARCHAR) || repeat(chr(CAST(97 + (i % 26) AS INTEGER)), 40000)
                ELSE printf('%06d-', i) || repeat(chr(CAST(65 + (i % 26) AS INTEGER)), 4200 + (i % 37))
            END,
            CASE
                WHEN i % 17 = 0 THEN NULL
                WHEN i % 19 = 0 THEN ''::BLOB
                ELSE encode(md5((i * 7)::VARCHAR) || repeat('x', 4500))
            END
         FROM range(20000) t(i);
         CHECKPOINT f;
         DELETE FROM f.t WHERE hash(rowid + 5) % 100 < 20;
         CHECKPOINT f;
         COPY (SELECT * FROM f.t) TO 'f.parquet' (DICTIONARY_SIZE_LIMIT 1);
         DETACH f;";
    for file in ["f.duckdb", "f.parquet"] {
        drop(std::fs::remove_file(dir.path().join(file)));
    }
    duckdb(dir.path(), sql);
    let file = Bytes::from(std::fs::read(dir.path().join("f.duckdb")).unwrap());
    let exported = Bytes::from(std::fs::read(dir.path().join("f.parquet")).unwrap());
    let expected = oracle(exported, &session).unwrap();
    let expected_arrow = arrow(expected.clone(), &session);

    let cell = scandal_duckdb_format::open(0, "t", &session);
    let audited = scandal::audit::file(cell, &file, &session).unwrap();
    assert_eq!(audited.len(), expected.len());
    assert_eq!(
        first_difference(&arrow(audited, &session), &expected_arrow),
        None
    );

    let full = scan(&mut rng, &file, None, &[0, 1, 2], &session).unwrap();
    let batches: Vec<_> = full
        .batches
        .into_iter()
        .map(|batch| arrow(batch, &session))
        .collect();
    let batch_refs: Vec<_> = batches.iter().map(AsRef::as_ref).collect();
    let got = arrow_select::concat::concat(&batch_refs).unwrap();
    assert_eq!(got.len(), expected_arrow.len());
    assert_eq!(first_difference(&got, &expected_arrow), None);
    assert_eq!(full.stats.bytes_overlapping, 0);
    assert!(full.twice <= full.stats.bytes_bridged);

    // Selecting a few rows from one vector must read only that vector's blocks, not the whole table.
    let filter = and(gt_eq(col("k"), lit(6200i64)), lt(col("k"), lit(6210i64)));
    let selective = scan(&mut rng, &file, Some(&filter), &[1], &session).unwrap();
    let sel_batches: Vec<_> = selective
        .batches
        .into_iter()
        .map(|batch| arrow(batch, &session))
        .collect();
    let sel_refs: Vec<_> = sel_batches.iter().map(AsRef::as_ref).collect();
    let sel_got = arrow_select::concat::concat(&sel_refs).unwrap();
    assert!(!sel_got.is_empty() && sel_got.len() <= 10);
    assert!(
        selective.stats.bytes_read < full.stats.bytes_read / 10,
        "selective read {} vs full read {}",
        selective.stats.bytes_read,
        full.stats.bytes_read
    );
}

#[test]
fn zstd_damaged_inputs_are_errors() {
    const BLOCK: usize = 16_384;
    let dir = tempfile::tempdir().unwrap();
    duckdb(
        dir.path(),
        &format!(
            "SET threads = 1; PRAGMA force_compression = 'zstd';
             ATTACH 'f.duckdb' AS f (STORAGE_VERSION 'v1.2.0', BLOCK_SIZE {BLOCK}, ROW_GROUP_SIZE 4096);
             CREATE TABLE f.t (a VARCHAR);
             INSERT INTO f.t SELECT
                (SELECT string_agg(md5((i * 100 + j)::VARCHAR), '') FROM range(6) r(j)) || repeat('a', 4500) AS a
             FROM range(4096) t(i);
             CHECKPOINT f;
             PRAGMA force_compression = 'uncompressed';
             CREATE TABLE f.other (a VARCHAR);
             INSERT INTO f.other SELECT repeat('b', 20000) FROM range(2) t(i);
             CHECKPOINT f; DETACH f;"
        ),
    );
    let sound = std::fs::read(dir.path().join("f.duckdb")).unwrap();
    let blocks =
        || (0..(sound.len() - 3 * 4096) / BLOCK).map(|id| (id as i64, 3 * 4096 + id * BLOCK));

    // Locate `t`'s 2-vector ZSTD segment header block: `page_ids[0] == -1`, `page_offsets[0] == 56`.
    let (seg_id, seg_at) = blocks()
        .find(|&(_, at)| {
            sound[at + 8..at + 16] == (-1_i64).to_le_bytes()
                && sound[at + 24..at + 28] == 56_u32.to_le_bytes()
        })
        .unwrap();
    let vec1_page = i64::from_le_bytes(sound[seg_at + 16..seg_at + 24].try_into().unwrap());
    assert!(vec1_page >= 0);
    let vec1_at = 3 * 4096 + (vec1_page as usize) * BLOCK;
    // Locate a block owned by `other` (all 'b's after its length).
    let (foreign_id, _) = blocks()
        .find(|&(_, at)| {
            sound[at + 8..at + 12] == 20_000_u32.to_le_bytes() && sound[at + 12] == b'b'
        })
        .unwrap();

    let patch = |block_at: usize, edit_off: usize, bytes: &[u8]| -> Bytes {
        let mut file = sound.clone();
        file[block_at + 8 + edit_off..block_at + 8 + edit_off + bytes.len()].copy_from_slice(bytes);
        let sum = DuckDbChecksum::compute(&file[block_at + 8..block_at + BLOCK]);
        file[block_at..block_at + 8].copy_from_slice(&sum.to_le_bytes());
        file.into()
    };

    let session = scandal::session::new_scan_session();
    let check_err = |corrupt: Bytes, needle: &str| {
        let err = scan(&mut Rng(0), &corrupt, None, &[0], &session)
            .map(|_| ())
            .unwrap_err()
            .to_string();
        assert!(err.contains(needle), "expected {needle:?} in {err}");
    };

    // 1. Vector `page_id` pointing to a block owned by another table/segment.
    check_err(
        patch(seg_at, 8, &foreign_id.to_le_bytes()),
        "is not one of its segment",
    );
    // 2. Continuation pointer at the end of an overflow block pointing to the segment's own block
    //    or to a foreign block.
    check_err(
        patch(vec1_at, BLOCK - 8 - 8, &seg_id.to_le_bytes()),
        "is not one of its segment",
    );
    check_err(
        patch(vec1_at, BLOCK - 8 - 8, &foreign_id.to_le_bytes()),
        "is not one of its segment",
    );
    // 3. Out-of-bounds `page_offset` (>= block payload space).
    check_err(
        patch(seg_at, 16, &(BLOCK as u32).to_le_bytes()),
        "out of bounds",
    );
    // 4. `uncompressed_size` disagreeing with sum of string lengths.
    check_err(
        patch(seg_at, 24, &123_u64.to_le_bytes()),
        "string lengths sum",
    );
    // 5. Corrupt ZSTD frame header bytes (starts at `vec1_offset + 2048 * 4`).
    let vec1_off = u32::from_le_bytes(sound[seg_at + 28..seg_at + 32].try_into().unwrap()) as usize;
    let frame_off = vec1_off + 2048 * 4;
    let (frame_block_at, frame_in_block) = if frame_off + 4 <= BLOCK - 16 {
        (vec1_at, frame_off)
    } else {
        let next_page = i64::from_le_bytes(
            sound[vec1_at + BLOCK - 8..vec1_at + BLOCK]
                .try_into()
                .unwrap(),
        );
        (
            3 * 4096 + (next_page as usize) * BLOCK,
            frame_off - (BLOCK - 16),
        )
    };
    check_err(
        patch(frame_block_at, frame_in_block, &[0xff, 0xff, 0xff, 0xff]),
        "ZSTD",
    );
}

#[test]
fn matches_duckdb() {
    let env = |name: &str, or: u64| {
        std::env::var(name)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(or)
    };
    let session = scandal::session::new_scan_session();
    let (first, count) = (env("SCANDAL_SEED", 0), env("SCANDAL_CASE_COUNT", 60));
    check_files(first..first + count, session);
}

#[test]
fn shared_blocks_across_groups() {
    check_files(
        [605, 295, 846, 864, 1530, 1799],
        scandal::session::new_scan_session(),
    );
}

fn check_files(seeds: impl IntoIterator<Item = u64>, session: VortexSession) {
    let mut count = 0;
    let dir = tempfile::tempdir().unwrap();
    let (mut selected, mut skipped, mut twice, mut read) = (0, 0, 0, 0);
    for seed in seeds {
        count += 1;
        let mut rng = Rng(seed);
        let (file, exported, sql) = write(&mut rng, dir.path());
        let whole = oracle(exported, &session);
        let cell = scandal_duckdb_format::open(0, "t", &session);
        match scandal::audit::file(cell, &file, &session) {
            Ok(rows) => {
                assert_eq!(
                    rows.len(),
                    whole.as_ref().map_or(0, |a| a.len()),
                    "seed {seed}"
                );
                if let Some(expected) = &whole {
                    let got = arrow(rows, &session);
                    assert_eq!(
                        first_difference(&got, &arrow(expected.clone(), &session)),
                        None,
                        "seed {seed}"
                    );
                }
            }
            Err(e) => panic!("seed {seed}: {e}\n{sql}"),
        }
        let Some(whole) = whole else { continue };
        let names = whole.dtype().as_struct_fields().names().clone();
        for _ in 0..8 {
            let filter = (rng.below(8) > 0).then(|| predicate(&mut rng, &whole, &session, 2));
            let mut projection: Vec<_> = (0..names.len()).filter(|_| rng.below(3) > 0).collect();
            if projection.is_empty() {
                projection.push(0);
            }
            let context =
                format!("seed {seed}, filter {filter:?}, projection {projection:?}\n{sql}");

            let mut ctx = session.create_execution_ctx();
            let picked: Vec<_> = projection.iter().map(|&c| names[c].clone()).collect();
            let mut want = whole
                .clone()
                .execute::<VortexStruct>(&mut ctx)
                .unwrap()
                .project(&picked)
                .unwrap()
                .into_array();
            if let Some(filter) = &filter {
                let keep = apply_bound_rebound(whole.clone(), &filter.bind(whole.dtype()).unwrap())
                    .unwrap();
                let keep = keep
                    .execute::<BoolArray>(&mut ctx)
                    .unwrap()
                    .to_mask_fill_null_false(&mut ctx)
                    .unwrap();
                want = want.filter(keep).unwrap();
            }
            let want = arrow(want, &session);

            let got = scan(&mut rng, &file, filter.as_ref(), &projection, &session)
                .unwrap_or_else(|error| panic!("{error}\n{context}"));
            let stats = got.stats;
            let batches: Vec<_> = got
                .batches
                .into_iter()
                .map(|batch| arrow(batch, &session))
                .collect();
            let batches: Vec<_> = batches.iter().map(|batch| batch.as_ref()).collect();
            let rows = if batches.is_empty() {
                want.slice(0, 0)
            } else {
                arrow_select::concat::concat(&batches).unwrap()
            };
            assert_eq!(rows.len(), want.len(), "{context}");
            if let Some(row) = first_difference(&rows, &want) {
                panic!(
                    "row {row}: {:?}, not {:?}\n{context}",
                    rows.slice(row, 1),
                    want.slice(row, 1)
                );
            }
            assert_eq!(stats.bytes_overlapping, 0, "{context}");
            selected += usize::from(!want.is_empty() && want.len() < whole.len());
            skipped += usize::from(stats.bytes_read == 0);
            assert!(
                got.twice <= stats.bytes_bridged,
                "unexpected reread {}, {stats:?} {context}",
                got.twice
            );
            twice += got.twice;
            read += stats.bytes_read;
        }
    }
    println!(
        "{count} files: {selected} selective queries, {skipped} without a read, {read} bytes, {twice} of them again"
    );
}

#[test]
fn metadata_is_read_only_for_what_is_asked() {
    let dir = tempfile::tempdir().unwrap();
    let columns: Vec<_> = (0..300).map(|c| format!("i * {c} AS c{c}")).collect();
    let sql = format!(
        "ATTACH 'f.duckdb' AS f (BLOCK_SIZE 16384, ROW_GROUP_SIZE 2048);
         CREATE TABLE f.t AS SELECT {} FROM range(20480) t(i);
         DELETE FROM f.t WHERE c1 % 2 = 0; CHECKPOINT f;",
        columns.join(", ")
    );
    duckdb(dir.path(), &sql);
    let file = Bytes::from(std::fs::read(dir.path().join("f.duckdb")).unwrap());
    let session = scandal::session::new_scan_session();
    let (plan, opening) = load(
        &scandal_duckdb_format::open(0, "t", &session),
        &file,
        &session,
    )
    .unwrap();
    let Shape::Concat { row_ends, .. } = plan.shape() else {
        panic!("{plan:?}")
    };
    let (mut one, mut all) = (0, 0);
    for group in 0..row_ends.len() {
        let group = plan.get(group).unwrap();
        for column in 0..300 {
            let (_, read) = load(
                group.field(column).unwrap().refinement().unwrap(),
                &file,
                &session,
            )
            .unwrap();
            all += read;
            one += if column == 7 { read } else { 0 };
        }
    }
    let blocks = |bytes: u64| bytes / 16_384;
    println!(
        "{} groups, blocks: {} to open, {} for one column, {} for all",
        row_ends.len(),
        blocks(opening),
        blocks(one),
        blocks(all)
    );
    assert!(
        blocks(one) <= 2 * row_ends.len() as u64,
        "one column needs the metadata of others"
    );
    let kept = scan(&mut Rng(0), &file, None, &[7], &session)
        .unwrap()
        .batches
        .iter()
        .map(|batch| batch.len())
        .sum::<usize>();
    assert_eq!(kept, 10_240);
    let audited = scandal::audit::audit(&plan, &[(0, &file)], &session).unwrap();
    let visible = arrow(audited, &session);
    let ids = visible
        .as_struct()
        .column(1)
        .as_primitive::<arrow_array::types::Int64Type>();
    assert!(ids.values().iter().copied().eq((1..20_480).step_by(2)));
}

#[test]
fn commits_outside_the_file_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("f.duckdb");
    let check = || {
        scandal_duckdb_format::wal_paths(path.to_str().unwrap())
            .iter()
            .try_for_each(|wal| {
                scandal_duckdb_format::ensure_checkpointed(
                    wal,
                    std::fs::metadata(wal).map_or(0, |found| found.len()),
                )
            })
    };
    let session = scandal::session::new_scan_session();
    let rows = || {
        let file = Bytes::from(std::fs::read(&path).unwrap());
        scan(&mut Rng(0), &file, None, &[0], &session)
            .unwrap()
            .batches
            .iter()
            .map(|batch| batch.len())
            .sum::<usize>()
    };
    let sql =
        "ATTACH 'f.duckdb' AS f; CREATE TABLE f.t AS SELECT i FROM range(10) t(i); CHECKPOINT f;
         PRAGMA disable_checkpoint_on_shutdown; INSERT INTO f.t VALUES (10);";
    duckdb(dir.path(), sql);
    // The file alone looks complete.
    assert_eq!(rows(), 10);
    let error = check().unwrap_err().to_string();
    assert!(error.contains("f.duckdb.wal"), "{error}");
    duckdb(dir.path(), "ATTACH 'f.duckdb' AS f; CHECKPOINT f;");
    check().unwrap();
    assert_eq!(rows(), 11);
    assert_eq!(
        scandal_duckdb_format::wal_paths("s3://b/f?v=1")[0],
        "s3://b/f.wal?v=1"
    );
}

#[test]
fn a_nested_column_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    duckdb(
        dir.path(),
        "ATTACH 'f.duckdb' AS f; CREATE TABLE f.t AS SELECT 1 AS a, [1, 2] AS b;",
    );
    let file = Bytes::from(std::fs::read(dir.path().join("f.duckdb")).unwrap());
    let session = scandal::session::new_scan_session();
    let error = load(
        &scandal_duckdb_format::open(0, "t", &session),
        &file,
        &session,
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("Unsupported DuckDB"), "{error}");
}

/// Their names have the same FxHash.
#[test]
fn cached_catalog_and_blocks_follow_the_file_revision() -> VortexResult<()> {
    let store = Store::new(1 << 26);
    for revision in [1, 2] {
        let dir = tempfile::tempdir().unwrap();
        duckdb(dir.path(), &format!(
            "ATTACH 'f.duckdb' AS f;
             CREATE TABLE f.t AS SELECT (hash(i + {revision}) % 1000000000)::BIGINT AS x FROM range(10000) r(i);
             CREATE TABLE f.u AS SELECT -42::BIGINT AS x;
             COPY f.t TO 't.parquet'; COPY f.u TO 'u.parquet';"
        ));
        let file = Bytes::from(std::fs::read(dir.path().join("f.duckdb")).unwrap());
        let object = Object {
            name: b"f.duckdb".to_vec(),
            revision: vec![revision],
        };
        for (name, warm) in [("t", false), ("u", true), ("t", true)] {
            let session = scandal::session::new_scan_session();
            let exported = std::fs::read(dir.path().join(format!("{name}.parquet"))).unwrap();
            let expected = oracle(exported.into(), &session).unwrap();
            let cell = scandal_duckdb_format::open(0, name, &session);
            let mut reads = vec![];
            let plan = Load::new(&cell, &session, std::slice::from_ref(&object))
                .with_store(
                    Some(Arc::clone(&store)),
                    Default::default(),
                    Arc::new(|| 0),
                    Default::default(),
                )
                .run(
                    |span| {
                        reads.push(span);
                        Ok(slice(&file, span))
                    },
                    || unreachable!(),
                )?;
            assert_eq!(reads.iter().any(|s| s.offset == 0), !warm);
            let query = Query {
                rows: None,
                filter: None,
                ordered: true,
                wanted: Wanted::All,
                emit: scandal::fields::Path::project(plan.dtype(), vec![FieldOrdinal(0).into()])?,
            };
            let mut config = Config::new(session.clone());
            config.objects = vec![object.clone()].into();
            config.store = Some(Arc::clone(&store));
            let scan = Scan::open(Arc::clone(&plan), query, config)?;
            let result = drive(&mut Rng(0), &scan, &file)?;
            let arrays = result
                .batches
                .into_iter()
                .map(|a| arrow(a, &session))
                .collect::<Vec<_>>();
            let refs = arrays.iter().map(|a| a.as_ref()).collect::<Vec<_>>();
            assert_eq!(
                &arrow_select::concat::concat(&refs)?,
                &arrow(expected, &session)
            );
            if name == "t" {
                assert_eq!(result.stats.reads == 0, warm);
                assert_eq!(reads.is_empty(), warm);
            }
        }
    }
    Ok(())
}

#[test]
fn two_tables_of_one_file_are_apart() {
    let dir = tempfile::tempdir().unwrap();
    let names = ["T¡e$aAAT¡e$aAA", "ùrめgvùrめgv"];
    duckdb(
        dir.path(),
        &format!(
            "ATTACH 'f.duckdb' AS f; CREATE TABLE f.\"{}\" AS SELECT 1 AS a; CREATE TABLE f.\"{}\" AS SELECT 2 AS a;",
            names[0], names[1]
        ),
    );
    let file = Bytes::from(std::fs::read(dir.path().join("f.duckdb")).unwrap());
    let session = scandal::session::new_scan_session();
    let dtype = load(
        &scandal_duckdb_format::open(0, names[0], &session),
        &file,
        &session,
    )
    .unwrap()
    .0
    .dtype()
    .clone();
    let tables = names.map(|name| {
        Arc::new(Plan::unopened(
            1,
            dtype.clone(),
            scandal_duckdb_format::open(0, name, &session),
        ))
    });
    let plan = Plan::concat(dtype, tables.to_vec()).unwrap();
    let plan = tables.iter().fold(plan, |plan, table| {
        plan.holding(table.refinement().unwrap())
    });
    let audited = scandal::audit::audit(&plan, &[(0, &file)], &session).unwrap();
    let visible = arrow(audited, &session);
    assert_eq!(
        visible
            .as_struct()
            .column(0)
            .as_primitive::<arrow_array::types::Int32Type>()
            .values()
            .as_ref(),
        &[1, 2]
    );
    let scanned = drain(&mut Rng(0), Arc::new(plan), &file, None, &[0], &session).unwrap();
    let values: Vec<i32> = scanned
        .batches
        .into_iter()
        .flat_map(|batch| {
            arrow(batch, &session)
                .as_struct()
                .column(0)
                .as_primitive::<arrow_array::types::Int32Type>()
                .values()
                .to_vec()
        })
        .collect();
    assert_eq!(values, [1, 2]);
}

/// A long string starts, or goes on, in a sound block that is not one of its segment's own: in one of
/// another segment, or in the one with its marker, which is in memory already.
#[test]
fn a_string_in_a_block_that_is_not_its_own_is_an_error() {
    const BLOCK: usize = 16_384;
    let dir = tempfile::tempdir().unwrap();
    duckdb(dir.path(), &format!(
        "SET force_compression = 'uncompressed'; ATTACH 'f.duckdb' AS f (BLOCK_SIZE {BLOCK}, ROW_GROUP_SIZE 2048);
         CREATE TABLE f.t AS SELECT repeat(chr(CAST(97 + i // 2048 AS INTEGER)), CASE WHEN i % 2048 = 0 THEN 20000 ELSE 1 END) AS a FROM range(4096) t(i);"
    ));
    let sound = std::fs::read(dir.path().join("f.duckdb")).unwrap();
    let blocks =
        || (0..(sound.len() - 3 * 4096) / BLOCK).map(|id| (id as u64, 3 * 4096 + id * BLOCK));
    let count = |block: usize, letter: u8| {
        sound[block..block + BLOCK]
            .iter()
            .filter(|&&byte| byte == letter)
            .count()
    };
    // The first follows its length. In the segment it is the last, and what follows is empty.
    let first = |letter: u8| {
        blocks()
            .find(|&(_, at)| {
                sound[at + 8..at + 12] == 20_000_u32.to_le_bytes() && sound[at + 12] == letter
            })
            .unwrap()
    };
    let (own, start) = first(b'b');
    let (id, segment) = blocks()
        .find(|&(_, at)| (2000..3000).contains(&count(at, b'b')))
        .unwrap();
    let marker = [own.to_le_bytes().as_slice(), &0_i32.to_le_bytes()].concat();
    let marker = segment
        + sound[segment..segment + BLOCK]
            .windows(12)
            .rposition(|word| word == marker)
            .unwrap();
    let session = scandal::session::new_scan_session();
    // The number of the next block ends each block.
    for (block, at, to) in [
        (segment, marker, first(b'a').0),
        (start, start + BLOCK - 8, first(b'a').0),
        (start, start + BLOCK - 8, id),
    ] {
        let mut file = sound.clone();
        file[at..at + 8].copy_from_slice(&to.to_le_bytes());
        let sum = DuckDbChecksum::compute(&file[block + 8..block + BLOCK]);
        file[block..block + 8].copy_from_slice(&sum.to_le_bytes());
        let error = scan(&mut Rng(0), &file.into(), None, &[0], &session)
            .map(|_| ())
            .unwrap_err()
            .to_string();
        assert!(
            error.contains(&format!("DuckDB block {to} is not one of its segment")),
            "{error}"
        );
    }
}

/// A string of a segment without long ones claims to be one, and points into its own block.
#[test]
fn a_long_string_in_a_segment_that_lists_none_is_an_error() {
    const BLOCK: usize = 16_384;
    let dir = tempfile::tempdir().unwrap();
    duckdb(dir.path(), &format!(
        "SET force_compression = 'uncompressed'; ATTACH 'f.duckdb' AS f (BLOCK_SIZE {BLOCK});
         CREATE TABLE f.t AS SELECT CASE i WHEN 0 THEN 'long at here' WHEN 1 THEN 'size' || 'evil' ELSE 'x' END AS a FROM range(100) t(i);"
    ));
    let mut file = std::fs::read(dir.path().join("f.duckdb")).unwrap();
    let find = |file: &[u8], bytes: &[u8]| {
        file.windows(bytes.len())
            .position(|word| word == bytes)
            .unwrap()
    };
    // The strings are stored back to front, and so are the ends that come before them.
    let evil = find(&file, b"sizeevillong at here");
    let id = (evil - 3 * 4096) / BLOCK;
    let block = 3 * 4096 + id * BLOCK;
    let ends = block
        + find(
            &file[block..block + BLOCK],
            &[12_i32, 20, 21].map(i32::to_le_bytes).concat(),
        );
    file[ends..ends + 4].copy_from_slice(&(-12_i32).to_le_bytes());
    file[evil..evil + 4].copy_from_slice(&4_u32.to_le_bytes());
    file[evil + 8..evil + 16].copy_from_slice(&(id as u64).to_le_bytes());
    file[evil + 16..evil + 20].copy_from_slice(&((evil - block - 8) as u32).to_le_bytes());
    let sum = DuckDbChecksum::compute(&file[block + 8..block + BLOCK]);
    file[block..block + 8].copy_from_slice(&sum.to_le_bytes());
    let rows = scan(
        &mut Rng(0),
        &file.into(),
        None,
        &[0],
        &scandal::session::new_scan_session(),
    );
    let error = rows.map(|_| ()).unwrap_err().to_string();
    assert!(error.contains("lists no overflow blocks"), "{error}");
}

/// Unlike for `==`, NaN equals itself and the zeros differ.
fn first_difference(a: &ArrayRef, b: &ArrayRef) -> Option<usize> {
    let rows = |array: &ArrayRef| {
        let columns = array.as_struct().columns().to_vec();
        let fields = columns
            .iter()
            .map(|c| arrow_row::SortField::new(c.data_type().clone()))
            .collect();
        arrow_row::RowConverter::new(fields)
            .unwrap()
            .convert_columns(&columns)
            .unwrap()
    };
    rows(a).iter().zip(rows(b).iter()).position(|(a, b)| a != b)
}

#[path = "../../scandal/tests/support/aggregate.rs"]
mod aggregate;
#[path = "../../scandal/tests/support/image.rs"]
mod image;
use scandal::plan::{AggRequest, IntegerSum, SumWidth};
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::aggregate_fn::fns::{max::Max, min::Min};

#[test]
fn exact_prefixes_limits_and_deleted_extrema() -> VortexResult<()> {
    let session = scandal::session::new_scan_session();
    for deleted in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let delete = if deleted {
            "DELETE FROM f.t WHERE x = 99;"
        } else {
            ""
        };
        duckdb(dir.path(), &format!("ATTACH 'f.duckdb' AS f (STORAGE_VERSION 'v1.5.0');
            CREATE TABLE f.t(x BIGINT, a VARCHAR, b VARCHAR, u UBIGINT, d DECIMAL(38,2), y DOUBLE);
            INSERT INTO f.t VALUES
                (3, 'aaaaaaaaaaaaa-tail', 'a', 18446744073709551615, '999999999999999999999999999999999999.99', '-0.0'),
                (7, 'z', 'zzzzzzzzzzzzz-tail', 2, '-999999999999999999999999999999999999.99', 'NaN'),
                (99, 'm', 'n', 0, 0, 8);
            CHECKPOINT f; {delete} CHECKPOINT f; DETACH f;"));
        let file = Bytes::from(std::fs::read(dir.path().join("f.duckdb")).unwrap());
        let (plan, _) = load(
            &scandal_duckdb_format::open(0, "t", &session),
            &file,
            &session,
        )?;
        let field = |i, func| AggRequest::top_field(plan.dtype(), FieldOrdinal(i), func);
        let requests = vec![
            field(0, Max.bind(Default::default()))?,
            field(1, Min.bind(Default::default()))?,
            field(2, Max.bind(Default::default()))?,
            field(3, Max.bind(Default::default()))?,
            field(3, IntegerSum.bind(SumWidth::Wrapping))?,
            field(4, Min.bind(Default::default()))?,
            field(4, Max.bind(Default::default()))?,
            field(5, Min.bind(Default::default()))?,
        ];
        let (v, stats) = aggregate::reduce(
            plan.clone(),
            &session,
            std::slice::from_ref(&file),
            vec![requests[0].clone()],
            None,
            None,
        );
        assert_eq!(v[0], (if deleted { 7i64 } else { 99 }).into());
        assert_eq!(stats.pages_decoded > 0, deleted);
        let (actual, _) = image::reduce(
            plan.clone(),
            &session,
            std::slice::from_ref(&file),
            |i| Object {
                name: i.to_le_bytes().to_vec(),
                revision: vec![],
            },
            requests.clone(),
            None,
        );
        let (v, _) = aggregate::reduce(plan, &session, &[file], requests, None, None);
        assert_eq!(actual, v);
        assert_eq!(v[0], (if deleted { 7i64 } else { 99 }).into());
        assert_eq!(v[1], "aaaaaaaaaaaaa-tail".into());
        assert_eq!(v[2], "zzzzzzzzzzzzz-tail".into());
        assert_eq!(v[3], u64::MAX.into());
        assert_eq!(v[4], 1u64.into());
        let limit = 10i128.pow(38) - 1;
        for (value, expected) in v[5..7].iter().zip([-limit, limit]) {
            assert_eq!(
                value.as_decimal().decimal_value().unwrap().cast::<i128>(),
                Some(expected)
            );
        }
        assert_eq!(
            v[7].as_primitive().as_::<f64>().unwrap().to_bits(),
            (-0.0f64).to_bits()
        );
    }
    Ok(())
}

#[path = "../../scandal/tests/support/shares.rs"]
mod shares;

#[test]
fn shares_match_source() {
    let session = scandal::session::new_scan_session();
    for compression in ["uncompressed", "auto", "zstd"] {
        let dir = tempfile::tempdir().unwrap();
        let (pragma, pad) = if compression == "zstd" {
            ("PRAGMA force_compression = 'zstd';", 4200)
        } else {
            ("", 0)
        };
        let prefix = "z".repeat(pad);
        let sql_str = if pad > 0 {
            format!("repeat('z', {pad}) || 'text ' || i % 700")
        } else {
            "'text ' || i % 700".to_owned()
        };
        duckdb(dir.path(), &format!("SET force_compression = '{compression}'; {pragma}
            ATTACH 'f.duckdb' AS f (STORAGE_VERSION 'v1.2.0', BLOCK_SIZE 16384, ROW_GROUP_SIZE 4096);
            CREATE TABLE f.t AS SELECT i * 7919 % 9001 AS k, CASE WHEN i % 5 <> 0 THEN {sql_str} END AS s, i / 3.0 AS d FROM range(9000) r(i);
            CHECKPOINT f; DELETE FROM f.t WHERE k % 3 = 0; CHECKPOINT f; DETACH f;"));
        let file = Bytes::from(std::fs::read(dir.path().join("f.duckdb")).unwrap());
        let plan = load(
            &scandal_duckdb_format::open(0, "t", &session),
            &file,
            &session,
        )
        .unwrap()
        .0;
        shares::check(
            || Arc::clone(&plan),
            &shares::file(&file),
            &session,
            "k",
            &[0, 1, 2],
            (0..9000i64).filter(|i| i * 7919 % 9001 % 3 != 0).map(|i| {
                (
                    i as u64,
                    vec![
                        (i * 7919 % 9001).into(),
                        (i % 5 != 0)
                            .then(|| format!("{prefix}text {}", i % 700))
                            .into(),
                        (i as f64 / 3.0).into(),
                    ],
                )
            }),
        );
    }
}

#[test]
fn duckdb_v152_empty_table_all_deleted_custom_schema_hugeint_uuid_and_checksum_fault()
-> VortexResult<()> {
    let dir = tempfile::tempdir().unwrap();
    let sql = "
        ATTACH 'edge_cases.duckdb' AS edge_cases;
        USE edge_cases;
        CREATE TABLE empty_tbl (id BIGINT NOT NULL, name VARCHAR, price DECIMAL(10, 2));
        CREATE TABLE all_deleted_tbl AS SELECT i AS id, 'row_' || i AS label FROM range(5000) tbl(i);
        DELETE FROM all_deleted_tbl;
        CREATE SCHEMA analytics;
        CREATE TABLE analytics.events (
            seq BIGINT NOT NULL,
            big_id HUGEINT,
            uid UUID
        );
        INSERT INTO analytics.events VALUES
            (1, 123456789012345678901234567890::HUGEINT, '550e8400-e29b-41d4-a716-446655440000'::UUID),
            (2, -98765432109876543210987654321::HUGEINT, '00000000-0000-0000-0000-000000000001'::UUID),
            (3, NULL, NULL);
        CHECKPOINT;
    ";
    duckdb(dir.path(), sql);
    let file = Bytes::from(std::fs::read(dir.path().join("edge_cases.duckdb")).unwrap());
    let session = scandal::session::new_scan_session();
    let read = |file: &Bytes, table: &str, columns: &[usize]| {
        let (plan, _) = load(
            &scandal_duckdb_format::open(0, table, &session),
            file,
            &session,
        )?;
        drain(&mut Rng(0), plan, file, None, columns, &session)
    };
    for table in ["empty_tbl", "all_deleted_tbl"] {
        let out = read(&file, table, &[0])?;
        assert!(out.batches.iter().all(|b| b.is_empty()));
    }
    let ev_batches = read(&file, "analytics.events", &[0, 1, 2])?.batches;
    let mut ctx = session.create_execution_ctx();
    assert_eq!(ev_batches.len(), 1);
    let st = ev_batches[0].clone().execute::<VortexStruct>(&mut ctx)?;
    assert_eq!(st.len(), 3);
    let huge = st
        .unmasked_field(1)
        .clone()
        .execute::<DecimalArray>(&mut ctx)?;
    let huge_vals = huge.buffer::<i128>();
    assert_eq!(huge_vals[0], 123_456_789_012_345_678_901_234_567_890_i128);
    assert_eq!(huge_vals[1], -98_765_432_109_876_543_210_987_654_321_i128);
    let huge_mask = huge.validity()?.execute_mask(3, &mut ctx)?;
    assert!(!huge_mask.value(2));

    let uid = st
        .unmasked_field(2)
        .clone()
        .execute::<VarBinViewArray>(&mut ctx)?;
    assert_eq!(
        uid.bytes_at(0).as_slice(),
        &[
            0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44,
            0x00, 0x00
        ]
    );
    assert_eq!(
        uid.bytes_at(1).as_slice(),
        &[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]
    );

    let mut corrupt = file.to_vec();
    corrupt[16] ^= 1;
    assert!(read(&Bytes::from(corrupt), "analytics.events", &[0, 1, 2]).is_err());

    // The first block follows three 4096-byte headers.
    let mut corrupt = file.to_vec();
    corrupt[12288 + 64] ^= 0x80;
    assert!(read(&Bytes::from(corrupt), "analytics.events", &[0, 1, 2]).is_err());
    Ok(())
}
