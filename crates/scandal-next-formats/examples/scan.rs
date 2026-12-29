//! One local worker, including file reads and Arrow export. Run with
//! `scan q18 3 parquet/*/lineitem.parquet` under benchmarks/ab.py.
//! Set HOLD to keep all output batches alive through the last export.
//! Run separately with VERIFY to count dictionary indices at export and
//! compare each batch with the session Arrow exporter outside benchmarks.
use std::env;
use std::fs::File;
use std::hint::black_box;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::{Arc, LazyLock};
use std::time::Instant;

use chrono::NaiveDate;
use scandal_next::destination::Packed;
use scandal_next::kernel::arrow::ScanArrowExt;
use scandal_next::plan::{AggRequest, Emit, Plan, Span};
use scandal_next::scan::{Config, Progress, Query, Scan, Wanted};
use scandal_next::seam::load;
use scandal_next::session::new_scan_session;
use vortex_array::ExecutionCtx;
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::aggregate_fn::fns::sum::Sum;
use vortex_array::arrays::Dict;
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_arrow::{ArrowExportOptions, ArrowSessionExt, CompactBuffers, ExecuteArrowExt};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_expr::{and, col, gt_eq, lit, lt, lt_eq, pack};
use vortex_functions::expr::like;
use vortex_temporal::datetime::{Date, TimeUnit};

fn query(name: &str, schema: &DType) -> VortexResult<Query> {
    let day = |y, m, d| -> VortexResult<_> {
        let date = NaiveDate::from_ymd_opt(y, m, d).ok_or_else(|| vortex_err!("invalid date"))?;
        Ok(lit(Scalar::extension::<Date>(
            TimeUnit::Days,
            Scalar::from(date.to_epoch_days()),
        )))
    };
    let range = |start, end| {
        Some(and(
            gt_eq(col("l_shipdate"), start),
            lt(col("l_shipdate"), end),
        ))
    };
    let (fields, filter) = match name {
        "q1" => (
            "l_quantity l_extendedprice l_discount l_tax l_returnflag l_linestatus l_shipdate",
            Some(lt_eq(col("l_shipdate"), day(1998, 9, 2)?)),
        ),
        "q4" => (
            "l_orderkey l_commitdate l_receiptdate",
            Some(lt(col("l_commitdate"), col("l_receiptdate"))),
        ),
        "q11" => ("ps_partkey ps_suppkey ps_availqty ps_supplycost", None),
        "q14" => (
            "l_partkey l_extendedprice l_discount l_shipdate",
            range(day(1995, 9, 1)?, day(1995, 10, 1)?),
        ),
        "q15" => (
            "l_suppkey l_extendedprice l_discount l_shipdate",
            range(day(1996, 1, 1)?, day(1996, 4, 1)?),
        ),
        "q18" => ("l_orderkey l_quantity", None),
        "q20" => (
            "l_partkey l_suppkey l_quantity l_shipdate",
            range(day(1994, 1, 1)?, day(1995, 1, 1)?),
        ),
        "string" => (
            "l_orderkey l_comment",
            Some(like(col("l_comment"), lit("%packages%"))),
        ),
        "sum" => ("l_quantity", None),
        _ => vortex_bail!("unknown scan {name}"),
    };
    let emit = if name == "sum" {
        Emit::scalar_aggregate(vec![AggRequest::expr(
            col(fields).bind(schema)?,
            Sum.bind(Default::default()),
        )])
    } else {
        let columns = fields
            .split_whitespace()
            .map(|s| (s, col(s)))
            .collect::<Vec<_>>();
        Emit::Project(pack(columns, Nullability::NonNullable).bind(schema)?)
    };
    Ok(Query {
        rows: None,
        filter: filter.map(|f| f.bind(schema)).transpose()?,
        emit,
        ordered: true,
        wanted: Wanted::All,
    })
}

fn now() -> u64 {
    static START: LazyLock<Instant> = LazyLock::new(Instant::now);
    u64::try_from(START.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

fn usage() -> (i64, i64, i64) {
    let mut r = std::mem::MaybeUninit::uninit();
    // SAFETY: getrusage initializes the entire record on success.
    let r = unsafe {
        assert_eq!(libc::getrusage(libc::RUSAGE_SELF, r.as_mut_ptr()), 0);
        r.assume_init()
    };
    let us = |t: libc::timeval| t.tv_sec * 1_000_000 + t.tv_usec;
    (us(r.ru_utime), us(r.ru_stime), r.ru_minflt)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = env::args().skip(1);
    let name = args.next().ok_or("scan NAME REPS FILE...")?;
    let reps: usize = args.next().ok_or("missing repetitions")?.parse()?;
    let paths: Vec<_> = args.map(PathBuf::from).collect();
    let formats = scandal_next_formats::defaults();
    if paths.is_empty() {
        return Err("missing files".into());
    }
    let reader = formats
        .all()
        .find(|f| f.matches(&paths[0]))
        .ok_or("unknown format")?;
    let reader = if reader.name() == "duckdb" {
        let table = if name == "q11" {
            "partsupp"
        } else {
            "lineitem"
        };
        reader
            .bind(&[("table".into(), table.into())].into())?
            .unwrap_or(reader)
    } else {
        reader
    };
    let verify = env::var_os("VERIFY").is_some();
    let hold = env::var_os("HOLD").is_some();
    let session = new_scan_session();
    vortex_layout::initialize(&session);
    vortex_file::register_default_encodings(&session);
    let opts = ArrowExportOptions::default().with(CompactBuffers(false));
    let mut ctx = ExecutionCtx::new(session.clone());
    for _ in 0..reps {
        let mut kept = Vec::new();
        let mut indices = 0;
        let mut packed = 0;
        let (u, s, f) = usage();
        let start = now();
        let files = paths
            .iter()
            .map(File::open)
            .collect::<Result<Vec<_>, _>>()?;
        let (mut reads, mut bytes, mut rows, mut batches) = (0, 0u64, 0, 0);
        let mut read = |span: Span| -> VortexResult<ByteBuffer> {
            let mut buf = vec![0; span.len as usize];
            files[span.object as usize].read_exact_at(&mut buf, span.offset)?;
            reads += 1;
            bytes += u64::from(span.len);
            Ok(buf.into())
        };
        let mut plans = vec![];
        for (i, file) in files.iter().enumerate() {
            let size = file.metadata()?.len();
            let tail = Span::trailer(i.try_into()?, size);
            let plan = load(&reader.open(tail, &session), &session, &mut read)?;
            plans.push(Arc::clone(plan.as_ref()));
        }
        let plan = Plan::concat(plans[0].dtype().clone(), plans)?;
        let query = query(&name, plan.dtype())?;
        let mut config = Config::new(session.clone());
        config.clock = now;
        let scan = Scan::open(Arc::new(plan), query, config)?;
        let mut worker = scan.worker();
        loop {
            match worker.step(now)? {
                Progress::Output(batch) => {
                    let target = session
                        .arrow()
                        .default_arrow_export_field(batch.array.dtype())?;
                    let reference = if verify {
                        for part in batch.array.depth_first_traversal() {
                            if part.is::<Packed>() {
                                packed += part.len();
                            } else if let Some(dict) = part.as_opt::<Dict>()
                                && matches!(dict.codes().dtype(), DType::Primitive(PType::U32, _))
                            {
                                indices += dict.codes().len();
                            }
                        }
                        Some(batch.array.clone().execute_arrow_with_options(
                            Some(&target),
                            &opts,
                            &mut ctx,
                        )?)
                    } else {
                        None
                    };
                    let output = black_box(batch.array.export_struct(&target, &opts, &mut ctx)?);
                    if let Some(expected) = reference {
                        assert!(
                            output.to_data() == expected.to_data(),
                            "batch {batches} differs"
                        );
                    }
                    rows += output.len();
                    batches += 1;
                    if hold {
                        kept.push(output);
                    }
                }
                Progress::Continue => {}
                Progress::Idle => {
                    while let Some(token) = scan.next_read(now()) {
                        let sent = now();
                        let result = read(token.span());
                        token.complete_timed(sent, now, result);
                    }
                }
                Progress::Done => break,
            }
        }
        if verify {
            eprintln!(
                "{name} verified {rows} rows in {batches} batches, {indices} u32 dictionary indices, {packed} packed rows"
            );
            continue;
        }
        let wall = now() - start;
        let (user, sys, faults) = usage();
        let (user, sys, faults) = (user - u, sys - s, faults - f);
        let cpu = (user + sys) * 1000;
        println!(
            "sample,{wall},{cpu},{rows} rows,{batches} batches,{reads} reads,{bytes} bytes,{user} user_us,{sys} sys_us,{faults} faults"
        );
    }
    Ok(())
}
