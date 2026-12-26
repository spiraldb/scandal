//! What it takes to open a table and to scan one of its columns, with every read of a round trip
//! answered at once, after 20 ms.
//!
//! `opening FILE TABLE COLUMN`

use std::fs::File;
use std::os::unix::fs::FileExt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use scandal::plan::FieldOrdinal;
use scandal_next::plan::{Cell, Plan, Span};
use scandal_next::scan::{Config, LinkEstimate, Progress, Query, Scan, Wanted};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;

static CLOCK: AtomicU64 = AtomicU64::new(0);
const LATENCY_NS: u64 = 20_000_000;

fn read(file: &File, span: Span) -> ByteBuffer {
    let mut bytes = vec![0; span.len as usize];
    file.read_exact_at(&mut bytes, span.offset).unwrap();
    ByteBuffer::from(bytes)
}

/// Steps until the plan is there, or to the end. The number of round trips.
#[inline(never)]
fn drive(scan: &Scan, file: &File, until: Option<&Cell<Arc<Plan>>>) -> VortexResult<usize> {
    let (mut worker, mut flying, mut trips) = (scan.worker(), vec![], 0);
    let now = || CLOCK.load(Relaxed);
    while until.is_none_or(|cell| scan.value(cell).is_none()) {
        match worker.step(now, usize::MAX)? {
            Progress::Done => break,
            Progress::Reads(reads) => flying.extend(reads),
            Progress::Idle => {
                trips += 1;
                CLOCK.fetch_add(LATENCY_NS, Relaxed);
                for issued in flying.drain(..) {
                    let bytes = read(file, issued.span());
                    issued.complete(now(), Ok(bytes));
                }
            }
            Progress::Output(_) | Progress::Continue => {}
        }
    }
    Ok(trips)
}

fn main() -> VortexResult<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let file = File::open(&args[0])?;
    let session = scandal::session::new_scan_session();
    let link = LinkEstimate { latency_ns: LATENCY_NS, bytes_per_s: 1 << 30 };
    let config = || Config { memory: 1 << 30, link, ..Config::new(session.clone()) };
    // A scan has to know the type and the rows of its root. Then it opens the table again by itself.
    let root = scandal_next_duckdb::open(0, &args[1], &session);
    let loading = Scan::load(&root, config());
    drive(&loading, &file, None)?;
    let known = loading.value(&root).expect("a loaded plan");
    let column = known.dtype().as_struct_fields().find(&args[2]).unwrap();
    let cell = scandal_next_duckdb::open(0, &args[1], &session);
    let plan = Arc::new(Plan::unopened(known.rows(), known.dtype().clone(), cell.clone()));
    let query = Query { rows: None, filter: None, emit: scandal_next::fields::Path::project(plan.dtype(), vec![FieldOrdinal(column).into()])?, ordered: false, wanted: Wanted::All };
    let scan = Scan::open(plan, query, config())?;
    for (name, until) in [("open", Some(&cell)), ("scan", None)] {
        let trips = drive(&scan, &file, until)?;
        let stats = scan.stats();
        println!("{name}: {trips} round trips, {} reads, {} bytes, {} wasted so far", stats.reads, stats.bytes_read, stats.bytes_wasted);
    }
    Ok(())
}
