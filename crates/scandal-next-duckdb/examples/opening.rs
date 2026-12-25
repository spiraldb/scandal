//! What it takes to open a table and to scan one of its columns, with every read of a round trip
//! answered at once, after 20 ms.
//!
//! `opening FILE TABLE COLUMN`

use std::fs::File;
use std::os::unix::fs::FileExt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};

use scandal::plan::FieldOrdinal;
use scandal_next::condition::Conditions;
use scandal_next::plan::{AnyCell, Cell, Input, Inputs, Need, Plan, Span, Step};
use scandal_next::scan::{Config, Lookahead, Progress, LinkEstimate, Query, Scan};
use vortex_array::VortexSessionExecute;
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;
use vortex_session::VortexSession;

static CLOCK: AtomicU64 = AtomicU64::new(0);
const LATENCY_NS: u64 = 20_000_000;

fn read(file: &File, span: Span) -> ByteBuffer {
    let mut bytes = vec![0; span.len as usize];
    file.read_exact_at(&mut bytes, span.offset).unwrap();
    ByteBuffer::from(bytes)
}

fn resolve(cell: &dyn AnyCell, file: &File) -> Arc<dyn std::any::Any + Send + Sync> {
    if let Some(value) = cell.ready() {
        return value;
    }
    let (mut inputs, mut needs) = (vec![], cell.inputs().to_vec());
    loop {
        inputs.extend(needs.iter().map(|need| match need {
            Need::Bytes(span) => Input::Bytes(read(file, *span)),
            Need::Value(cell) => Input::Value(resolve(cell.as_ref(), file)),
        }));
        match cell.parse(&Inputs(&inputs)).unwrap() {
            Step::Ready(value, _) => return value,
            Step::More(more) => needs = more,
        }
    }
}

/// Steps until the plan is there, or to the end. The number of round trips.
#[inline(never)]
fn drive(scan: &Scan, file: &File, session: &VortexSession, until: Option<&AtomicBool>) -> VortexResult<usize> {
    let mut ctx = session.create_execution_ctx();
    let mut trips = 0;
    while until.is_none_or(|opened| !opened.load(Relaxed)) {
        match scan.step(&mut ctx)? {
            Progress::Done => break,
            Progress::Idle => {
                trips += 1;
                let reads = scan.take_reads(usize::MAX);
                CLOCK.fetch_add(LATENCY_NS, Relaxed);
                for read_ in reads {
                    scan.complete(read_.id, Ok(read(file, read_.span)));
                }
            }
            _ => {}
        }
    }
    Ok(trips)
}

fn main() -> VortexResult<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let file = File::open(&args[0])?;
    let session = scandal::session::new_scan_session();
    // A scan has to know the type and the rows of its root. Then it opens the table again by itself.
    let known = resolve(scandal_next_duckdb::open(0, &args[1], &session).erase().as_ref(), &file);
    let known = known.downcast_ref::<Arc<Plan>>().unwrap();
    let column = known.dtype.as_struct_fields().find(&args[2]).unwrap();
    let (inner, opened) = (scandal_next_duckdb::open(0, &args[1], &session), Arc::new(AtomicBool::new(false)));
    let seen = Arc::clone(&opened);
    let cell = Cell::new(vec![Need::Value(inner.erase())], move |inputs| {
        seen.store(true, Relaxed);
        Ok(Step::Ready(inputs.value::<Arc<Plan>>(0).as_ref().clone(), 0))
    });
    let plan = Arc::new(Plan::unopened(known.rows, known.dtype.clone(), cell));
    let query = Query {
        conditions: Arc::new(Conditions::compile(&plan.dtype, None, &session)?),
        projection: vec![FieldOrdinal(column).into()],
        ordered: false,
        limit: None,
    };
    let link = LinkEstimate { latency_ns: LATENCY_NS, bytes_per_s: 1 << 30 };
    let config = Config { workers: 1, memory: 1 << 30, lookahead: Lookahead::Adaptive, clock: Arc::new(|| CLOCK.load(Relaxed)), link };
    let scan = Scan::open(plan, query, config)?;
    for (name, until) in [("open", Some(&*opened)), ("scan", None)] {
        let trips = drive(&scan, &file, &session, until)?;
        let stats = scan.stats();
        println!("{name}: {trips} round trips, {} reads, {} bytes, {} wasted so far", stats.reads, stats.bytes_read, stats.bytes_wasted);
    }
    Ok(())
}
