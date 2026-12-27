//! Runs one scan on the current engine, the new one, or parquet-rs, and says what it cost.
//! The file name says which format it is: `.vortex`, `.lance`, `.duckdb`, or else Parquet. `--table` is for DuckDB and is
//! `lineitem` if left out.
//!
//! `compare FILE CASE [--table NAME] [--engine old|new|both|arrow] [--workers N] [--io N] [--reps N] [--check] [--trace]`

//! Add `--store MB_PER_SECOND [--requests N] [--seed N]` for local object-store simulation.

#[cfg(feature = "heap")]
mod heap;
mod host;
mod new;
mod old;
mod queries;
mod store;

use std::fs::File;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::time::Instant;

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_row::{RowConverter, SortField};
use arrow_schema::{DataType, Field};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use rustix::time::{ClockId, clock_gettime};
use scandal::compile::apply_bound_rebound;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, StructArray};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray, RecursiveCanonical, VortexSessionExecute};
use vortex_arrow::{ArrowSessionExt, ExecuteArrowExt};
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

use crate::host::{Disk, Format, Job, Pool, run};
use crate::queries::Case;

fn cpu_ms() -> f64 {
    let t = clock_gettime(ClockId::ProcessCPUTime);
    t.tv_sec as f64 * 1e3 + t.tv_nsec as f64 * 1e-6
}

struct Args {
    file: String,
    format: Format,
    engine: String,
    pool: Pool,
    check: bool,
    trace: bool,
    rate: Option<usize>,
    requests: usize,
    seed: usize,
}

/// A row multiset in any order: rows, then two sums of row hashes.
#[derive(Default, Debug)]
struct Fingerprint([AtomicU64; 3]);

impl Fingerprint {
    fn add(&self, array: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        let err = |e| vortex_err!("{e}");
        let schema = ctx.session().arrow().to_arrow_schema(array.dtype())?;
        let target = Field::new("", DataType::Struct(schema.fields().clone()), false);
        let arrow = array.execute_arrow(Some(&target), ctx)?;
        let batch = RecordBatch::from(arrow.as_struct().clone());
        let fields = batch
            .columns()
            .iter()
            .map(|c| SortField::new(c.data_type().clone()))
            .collect();
        let rows = RowConverter::new(fields)
            .and_then(|c| c.convert_columns(batch.columns()))
            .map_err(err)?;
        for row in &rows {
            for (index, salt) in (0..2_u64).enumerate() {
                let mut hash = DefaultHasher::new();
                salt.hash(&mut hash);
                row.as_ref().hash(&mut hash);
                self.0[index + 1].fetch_add(hash.finish(), SeqCst);
            }
        }
        self.0[0].fetch_add(batch.num_rows() as u64, SeqCst);
        Ok(())
    }
}

/// The unit that is timed and counted: from an open file handle to canonical columns.
#[inline(never)]
fn measured<J: Job>(
    args: &Args,
    disk: &Disk,
    session: &VortexSession,
    open: impl FnOnce() -> VortexResult<J>,
    rows: &Fingerprint,
    batches: &[AtomicU64; 2],
) -> VortexResult<J> {
    let start = disk.trace.then(cpu_ms);
    let job = open()?;
    if let Some(start) = start {
        eprintln!("open_cpu_ms={:.3}", cpu_ms() - start);
    }
    run(
        &job,
        disk,
        &args.pool,
        || session.create_execution_ctx(),
        |array, ctx| {
            // Both engines may hand out encoded columns, so neither is done until they are canonical.
            let len = array.len() as u64;
            batches[0].fetch_add(1, SeqCst);
            batches[1].fetch_max(len, SeqCst);
            let array = array.execute::<RecursiveCanonical>(ctx)?;
            if args.check {
                return rows.add(array.0.into_array(), ctx);
            }
            rows.0[0].fetch_add(len, SeqCst);
            std::hint::black_box(array);
            Ok(())
        },
    )?;
    Ok(job)
}

fn arrow(
    case: &Case,
    args: &Args,
    session: &VortexSession,
    rows: &Fingerprint,
) -> VortexResult<()> {
    let err = |e| vortex_err!("{e}");
    let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(&args.file)?).map_err(err)?;
    let schema = Arc::clone(builder.schema());
    let mut ctx = session.create_execution_ctx();
    for batch in builder.build().map_err(err)? {
        let batch = batch.map_err(|e| vortex_err!("{e}"))?;
        let field = Field::new("", DataType::Struct(schema.fields().clone()), false);
        let array = session
            .arrow()
            .from_arrow_array(Arc::new(arrow_array::StructArray::from(batch)), &field)?;
        let columns = case.columns(array.dtype())?;
        let names: Vec<_> = columns
            .iter()
            .map(|&c| array.dtype().as_struct_fields().names()[c].clone())
            .collect();
        let mut out = array
            .clone()
            .execute::<StructArray>(&mut ctx)?
            .project(&names)?
            .into_array();
        if let Some(filter) = case.filter(array.dtype(), session)? {
            let keep = apply_bound_rebound(array, &filter)?.execute::<BoolArray>(&mut ctx)?;
            out = out.filter(keep.to_mask_fill_null_false(&mut ctx)?)?;
        }
        rows.add(out, &mut ctx)?;
    }
    Ok(())
}

#[inline(never)]
fn once(case: &Case, args: &Args, engine: &str, session: &VortexSession) -> VortexResult<f64> {
    let file = File::open(&args.file)?;
    let len = file.metadata()?.len();
    if matches!(args.format, Format::DuckDb { .. }) {
        for wal in scandal_next_duckdb::wal_paths(&args.file) {
            match std::fs::metadata(&wal) {
                Ok(found) => scandal_next_duckdb::ensure_checkpointed(&wal, found.len())?,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
    }
    let remote = args
        .rate
        .map(|rate| {
            store::Remote::new(
                &args.file,
                rate,
                args.requests,
                args.seed as u64,
                args.trace,
            )
        })
        .transpose()?;
    if args.trace && remote.is_some() {
        eprintln!("scan {engine} {}", args.seed);
    }
    let disk = Disk {
        remote,
        file,
        len,
        format: args.format.clone(),
        trace: args.trace,
        reads: 0.into(),
        bytes: 0.into(),
    };
    let rows = Fingerprint::default();
    let batches = <[AtomicU64; 2]>::default();
    #[cfg(feature = "heap")]
    let base = heap::begin();
    let cpu = cpu_ms();
    let start = Instant::now();
    let mut extra = String::new();
    match engine {
        "old" => drop(measured(
            args,
            &disk,
            session,
            || old::open(case, &disk, session, args.pool.workers),
            &rows,
            &batches,
        )?),
        "new" => {
            let job = measured(
                args,
                &disk,
                session,
                || new::open(case, &disk, session, args.pool.workers),
                &rows,
                &batches,
            )?;
            extra = format!(" {:?}", job.stats());
        }
        _ => arrow(case, args, session, &rows)?,
    }
    if let Some(remote) = &disk.remote {
        remote.drain()
    }
    let ms = start.elapsed().as_secs_f64() * 1e3;
    let cpu = cpu_ms() - cpu;
    #[cfg(feature = "heap")]
    println!("peak={}", heap::peak(base));
    let [n, a, b] = rows.0.map(AtomicU64::into_inner);
    let [batches, largest] = batches.map(AtomicU64::into_inner);
    let (reads, bytes, store_stats) = if let Some(remote) = &disk.remote {
        let (reads, bytes, peak) = remote.store.counts();
        (reads, bytes, format!(" peak={peak} seed={}", args.seed))
    } else {
        (
            disk.reads.into_inner(),
            disk.bytes.into_inner(),
            String::new(),
        )
    };
    if args.trace {
        eprintln!("{extra}");
    }
    println!(
        "{:12} {engine:5} rows={n} reads={reads} bytes={bytes} ms={ms:.2} hash={a:016x}{b:016x} batches={batches} largest={largest}{store_stats} cpu_ms={cpu:.3}",
        case.name
    );
    Ok(ms)
}

fn main() -> VortexResult<()> {
    let mut words = std::env::args().skip(1);
    let mut next = || words.next().ok_or_else(|| vortex_err!("missing argument"));
    let (file, name) = (next()?, next()?);
    let format = match file.rsplit('.').next() {
        Some("vortex") => Format::Vortex,
        Some("lance") => Format::Lance,
        Some("duckdb") => Format::DuckDb {
            table: "lineitem".into(),
        },
        _ => Format::Parquet,
    };
    let mut args = Args {
        file,
        format,
        engine: "both".into(),
        pool: Pool { workers: 1, io: 0 },
        check: false,
        trace: false,
        rate: None,
        requests: 128,
        seed: 0,
    };
    let mut reps = 1;
    while let Some(word) = words.next() {
        let mut number = || {
            words
                .next()
                .and_then(|n| n.parse().ok())
                .ok_or_else(|| vortex_err!("{word} needs a number"))
        };
        match word.as_str() {
            "--store" => args.rate = Some(number()?),
            "--requests" => args.requests = number()?,
            "--seed" => args.seed = number()?,
            "--workers" => args.pool.workers = number()?,
            "--io" => args.pool.io = number()?,
            "--reps" => reps = number()?,
            "--check" => args.check = true,
            "--table" => match &mut args.format {
                Format::DuckDb { table } => {
                    *table = words
                        .next()
                        .ok_or_else(|| vortex_err!("--table needs a name"))?
                }
                _ => return Err(vortex_err!("--table is for DuckDB files")),
            },
            "--trace" => args.trace = true,
            "--engine" => {
                args.engine = words
                    .next()
                    .ok_or_else(|| vortex_err!("--engine needs a name"))?
            }
            _ => return Err(vortex_err!("unknown argument {word}")),
        }
    }
    if let Some(rate) = args.rate
        && (!(1000..=3000).contains(&rate)
            || args.requests == 0
            || args.pool.io != 0
            || args.pool.workers == 0
            || !matches!(
                args.engine.as_str(),
                "old" | "new" | "both" | "new,old" | "old,new"
            ))
    {
        return Err(vortex_err!(
            "--store needs 1000..3000 MB/s, positive requests and workers, old/new and no --io"
        ));
    }
    let runtime = if matches!(args.format, Format::Lance) && args.engine != "new" {
        Some(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(args.pool.workers)
                .enable_all()
                .build()?,
        )
    } else {
        None
    };
    let session = scandal::session::new_scan_session();
    vortex_file::register_default_encodings(&session);
    if args.engine.split(',').any(|e| e == "arrow") && !matches!(args.format, Format::Parquet) {
        return Err(vortex_err!("parquet-rs reads Parquet files only"));
    }
    let engines = if args.engine == "both" {
        vec!["old", "new"]
    } else {
        args.engine.split(',').collect()
    };
    for case in queries::cases()
        .iter()
        .filter(|case| name.split(',').any(|n| n == case.name))
    {
        for rep in 0..reps {
            // Alternate, so that neither engine always runs on the other's warm allocator.
            for i in 0..engines.len() {
                let engine = engines[(i + rep) % engines.len()];
                let _entered = runtime
                    .as_ref()
                    .filter(|_| engine == "old")
                    .map(|rt| rt.enter());
                once(case, &args, engine, &session)?;
            }
            args.seed = args.seed.wrapping_add(1);
        }
    }
    Ok(())
}
