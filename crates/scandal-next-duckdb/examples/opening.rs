#![allow(
    clippy::unwrap_used,
    reason = "Fail fast on invalid inputs to this standalone measurement tool."
)]
//! What it takes to open a table and to scan one of its columns, with every read of a round trip
//! answered at once, after 20 ms.
//!
//! `opening FILE TABLE COLUMN`

use std::fs::File;
use std::os::unix::fs::FileExt;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use scandal_next::plan::FieldOrdinal;
use scandal_next::plan::Span;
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

/// Steps to the end. The number of round trips.
#[inline(never)]
fn drive(scan: &Scan, file: &File) -> VortexResult<usize> {
    let (mut worker, mut flying, mut trips) = (scan.worker(), vec![], 0);
    let now = || CLOCK.load(Relaxed);
    loop {
        let action = worker.step(now)?;
        if matches!(action, Progress::Continue | Progress::Idle)
            && let Some(read) = scan.next_read(now())
        {
            flying.push(read);
            continue;
        }
        match action {
            Progress::Done => break,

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
    let session = scandal_next::session::new_scan_session();
    let link = LinkEstimate {
        latency_ns: LATENCY_NS,
        bytes_per_s: 1 << 30,
    };
    let config = || Config {
        memory: 1 << 30,
        link,
        ..Config::new(session.clone())
    };
    let root = scandal_next_duckdb::open(0, &args[1], &session);
    let (mut trips, mut bytes) = (0, 0);
    // Each catalog block is discovered from its predecessor.
    let plan = scandal_next::seam::load(&root, &session, |span| {
        trips += 1;
        bytes += u64::from(span.len);
        CLOCK.fetch_add(LATENCY_NS, Relaxed);
        Ok(read(&file, span))
    })?;
    println!("open: {trips} round trips, {trips} reads, {bytes} bytes");
    let column = plan.dtype().as_struct_fields().find(&args[2]).unwrap();
    let query = Query {
        rows: None,
        filter: None,
        emit: scandal_next::fields::Path::project(plan.dtype(), vec![FieldOrdinal(column).into()])?,
        ordered: false,
        wanted: Wanted::All,
    };
    let scan = Scan::open(std::sync::Arc::clone(&(*plan)), query, config())?;
    let scan_trips = drive(&scan, &file)?;
    let stats = scan.stats();
    println!(
        "scan: {scan_trips} round trips, {} reads, {} bytes, {} wasted so far",
        trips + stats.reads,
        bytes + stats.bytes_read,
        stats.bytes_abandoned
    );
    Ok(())
}
