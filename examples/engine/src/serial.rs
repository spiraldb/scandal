use std::io::Write;
use std::path::Path;
use std::sync::Arc;

use scandal::format::Formats;
use scandal::plan::{Plan, Span};
use scandal::scan::{Batch, Config, Progress, Scan};
use scandal::seam::load;
use vortex_array::memory::MemorySessionExt;
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

use crate::{LocalFile, now, orders};

pub fn open_orders(session: &VortexSession) -> VortexResult<(LocalFile, Arc<Plan>)> {
    let mut file = tempfile::tempfile()?;
    file.write_all(&orders()?)?;
    let formats = Formats::new().file(scandal_parquet::Parquet);
    let reader = formats
        .of(Path::new("orders.parquet"))
        .ok_or_else(|| vortex_err!("unknown format"))?;

    let tail = Span::trailer(0, file.metadata()?.len());
    let file = LocalFile {
        file,
        allocator: session.allocator(),
    };
    let plan = load(&reader.open(tail, session), session, |s| file.pread(s))?;
    Ok((file, Arc::clone(plan.as_ref())))
}

pub fn local_config(session: VortexSession) -> Config {
    let mut config = Config::new(session);
    config.clock = Arc::new(now);
    config
}

pub fn run_serial(
    scan: &Scan,
    file: &LocalFile,
    mut on_batch: impl FnMut(Batch) -> VortexResult<()>,
) -> VortexResult<usize> {
    let mut worker = scan.worker();
    let mut rows = 0;
    loop {
        match worker.step(now)? {
            Progress::Output(batch) => {
                rows += batch.array.len();
                on_batch(batch)?;
            }
            Progress::Continue => {}
            Progress::Idle => {
                while let Some(read) = scan.next_read(now()) {
                    let sent = now();
                    let bytes = file.pread(read.span());
                    read.complete_timed(sent, now, bytes);
                }
            }
            Progress::Done => return Ok(rows),
        }
    }
}

pub fn count_rows(scan: &Scan, file: &LocalFile) -> VortexResult<usize> {
    run_serial(scan, file, |_| Ok(()))
}
