//! One scan over a directory of Parquet files with a filter and a limit, on one thread that also
//! reads. Prints how many footers the scan read, and what else.
//!
//! `directory DIR [--workers N]`

use std::collections::BTreeSet;
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use scandal::plan::FieldOrdinal;
use scandal_next::condition::Conditions;
use scandal_next::plan::{AnyCell, Cell, Directory, Input, Inputs, Need, Plan, Span, Step};
use scandal_next::scan::{Config, LinkEstimate, Lookahead, Progress, Query, Scan};
use vortex_array::VortexSessionExecute;
use vortex_array::dtype::DType;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};
use vortex_expr::{Expression, col, eq, lit};
use vortex_functions::expr::like;

type Case = (&'static str, Option<Expression>, &'static [&'static str]);

fn read(files: &[(PathBuf, u64)], span: Span) -> VortexResult<ByteBuffer> {
    let mut bytes = vec![0; span.len as usize];
    File::open(&files[span.object as usize].0)?.read_exact_at(&mut bytes, span.offset)?;
    Ok(bytes.into())
}

/// The type of the table, which a host has from its catalog.
fn dtype(cell: &Cell<Arc<Plan>>, files: &[(PathBuf, u64)]) -> VortexResult<DType> {
    let cell = cell.erase();
    let (mut inputs, mut needs) = (vec![], cell.inputs().to_vec());
    loop {
        for need in &needs {
            let Need::Bytes(span) = need else { return Err(vortex_err!("a footer needs only bytes")) };
            inputs.push(Input::Bytes(read(files, *span)?));
        }
        match AnyCell::parse(&*cell, &Inputs(&inputs))? {
            Step::Ready(plan, _) => return Ok(plan.downcast_ref::<Arc<Plan>>().ok_or_else(|| vortex_err!("a plan"))?.dtype.clone()),
            Step::More(more) => needs = more,
        }
    }
}

fn main() -> VortexResult<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let workers = args.iter().position(|arg| arg == "--workers").and_then(|at| args.get(at + 1)?.parse().ok()).unwrap_or(1);
    let mut paths: Vec<_> = std::fs::read_dir(args.first().ok_or_else(|| vortex_err!("expected a directory"))?)?.map(|entry| Ok(entry?.path())).collect::<VortexResult<_>>()?;
    paths.retain(|path| path.extension().is_some_and(|extension| extension == "parquet"));
    // By number.
    paths.sort_by_key(|path| (path.as_os_str().len(), path.clone()));
    let files = paths.into_iter().map(|path| {
        let len = path.metadata()?.len();
        Ok((path, len))
    }).collect::<VortexResult<Vec<_>>>()?;
    let files = Arc::new(files);
    let &(_, len) = files.first().ok_or_else(|| vortex_err!("no Parquet files in directory"))?;
    let session = scandal::session::new_scan_session();
    let dtype = dtype(&scandal_next_parquet::open(0, len, &session), &files)?;
    let paths = Arc::clone(&files);
    let reader = session.clone();
    let plan = Arc::new(Directory::lazy(dtype.clone(), files.len(), move |file| {
        scandal_next_parquet::open(file as u32, paths[file].1, &reader)
    }));
    let user = || Some(eq(col("UserID"), lit(1_267_383_562_303_170_908_i64)));
    let google = like(col("URL"), lit("%google%"));
    let cases: [Case; 4] = [
        ("all", None, &["UserID"]),
        ("CounterID = 62", Some(eq(col("CounterID"), lit(62_i32))), &["UserID", "EventTime"]),
        ("UserID = ...", user(), &["CounterID", "EventTime"]),
        ("URL like google", Some(google), &["UserID", "URL"]),
    ];
    println!("{} files, {workers} workers", files.len());
    for (name, filter, columns) in cases {
        for (ordered, limit) in [(true, Some(10)), (false, Some(10)), (false, None)] {
            if filter.is_none() && limit.is_none() {
                continue;
            }
            let filter = filter.as_ref().map(|filter| filter.bind(&dtype)).transpose()?;
            let fields = dtype.as_struct_fields();
            let projection = columns.iter().map(|name| fields.find(name).map(|field| FieldOrdinal(field).into()).ok_or_else(|| vortex_err!("no column {name}"))).collect::<VortexResult<_>>()?;
            let query = Query { conditions: Arc::new(Conditions::compile(&dtype, filter.as_ref(), &session)?), projection, ordered, limit };
            let start = Instant::now();
            let config = Config { workers, memory: 1 << 30, lookahead: Lookahead::Adaptive, clock: Arc::new(move || start.elapsed().as_nanos() as u64), link: LinkEstimate::LOCAL_DISK };
            let scan = Scan::open(Arc::clone(&plan), query, config)?;
            let mut ctx = session.create_execution_ctx();
            let (mut rows, mut found, mut footers, mut footer_bytes) = (0, BTreeSet::new(), BTreeSet::new(), 0);
            loop {
                match scan.step(&mut ctx)? {
                    Progress::Batch(batch) => {
                        rows += batch.array.len();
                        found.insert(Directory::locate(batch.start).0);
                    }
                    Progress::Continue => {}
                    Progress::Done => break,
                    Progress::Idle => {
                        for read_at in scan.take_reads(usize::MAX) {
                            let Span { object, offset, len } = read_at.span;
                            if offset + u64::from(len) == files[object as usize].1 {
                                footers.insert(object);
                                footer_bytes += u64::from(len);
                            }
                            scan.complete(read_at.id, read(&files, read_at.span));
                        }
                    }
                }
            }
            let stats = scan.stats();
            println!(
                "{name:<16} ordered={ordered:<5} limit={:<4} rows={rows} from {} files, footers={} ({footer_bytes} bytes), reads={} bytes={} wasted={} leaves={} peak={}",
                limit.map_or("none".into(), |limit| limit.to_string()), found.len(), footers.len(), stats.reads, stats.bytes_read, stats.bytes_wasted, stats.leaves_opened, stats.peak_bytes,
            );
        }
    }
    Ok(())
}
