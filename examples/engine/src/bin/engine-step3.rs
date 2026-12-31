use parking_lot::{Condvar, Mutex};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use scandal::scan::{Config, Progress, Scan};
use scandal::session::new_scan_session;
use tutorial_engine::{daily_refunds, now, open_orders, pread};
use vortex_error::VortexResult;

#[derive(Default)]
struct Bell {
    rung: Mutex<u64>,
    heard: Condvar,
}

impl Bell {
    fn ring(&self) {
        *self.rung.lock() += 1;
        self.heard.notify_all();
    }
    fn count(&self) -> u64 {
        *self.rung.lock()
    }
    fn wait(&self, seen: u64) {
        let mut rung = self.rung.lock();
        while *rung == seen {
            self.heard.wait(&mut rung);
        }
    }
}

fn main() -> VortexResult<()> {
    let session = new_scan_session();
    let (file, plan) = open_orders(&session)?;
    let query = daily_refunds(&plan)?;

    let workers = 4;
    let readers = 2;
    let work_bell = Arc::new(Bell::default());
    let read_bell = Arc::new(Bell::default());
    let mut config = Config::new(session);
    config.workers = workers;
    config.reads = readers;
    config.clock = Arc::new(now);
    {
        let b = Arc::clone(&work_bell);
        config.notify = Arc::new(move || b.ring());
    }
    {
        let b = Arc::clone(&read_bell);
        config.reader = Arc::new(move || b.ring());
    }

    let scan = Scan::open(plan, query, config)?;
    let done = AtomicBool::new(false);
    let out = Mutex::new(Vec::new());

    thread::scope(|scope| -> VortexResult<()> {
        for _ in 0..readers {
            scope.spawn(|| {
                loop {
                    // Take the count before checking for work so a wake can't slip past us.
                    let seen = read_bell.count();
                    if let Some(read) = scan.next_read(now()) {
                        let sent = now();
                        let bytes = pread(&file, read.span());
                        read.complete_timed(sent, now, bytes);
                    } else if done.load(Ordering::Acquire) {
                        return;
                    } else {
                        read_bell.wait(seen);
                    }
                }
            });
        }

        let mut handles = Vec::new();
        for id in 0..workers {
            let mut worker = scan.worker();
            let (work_bell, out) = (&work_bell, &out);
            handles.push(scope.spawn(move || -> VortexResult<()> {
                loop {
                    let seen = work_bell.count();
                    match worker.step(now)? {
                        Progress::Output(b) => out.lock().push((id, b.sequence, b.array.len())),
                        Progress::Continue => {}
                        Progress::Idle => work_bell.wait(seen),
                        Progress::Done => return Ok(()),
                    }
                }
            }));
        }

        let result = handles.into_iter().try_for_each(|h| {
            h.join()
                .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
        });
        done.store(true, Ordering::Release);
        read_bell.ring();
        result
    })?;

    let batches = out.into_inner();
    let total: usize = batches.iter().map(|&(_, _, n)| n).sum();
    for (worker_id, seq, rows) in &batches {
        println!("worker {worker_id} -> batch {seq}: {rows} rows");
    }
    assert_eq!(total, 1_000);
    println!("total: {total} rows in {} batches", batches.len());
    Ok(())
}
