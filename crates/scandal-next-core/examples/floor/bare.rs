//! The same work with no keys: a job is a counter of the reads it waits for, and nothing is shared.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering::AcqRel, Ordering::Relaxed};

use crate::pipe::{Cx, Engine};
use crate::shape::{Bytes, Plan, Shape, spin};

pub struct Bare {
    pub plan: Plan,
}

pub struct Job {
    pos: u64,
    stage: AtomicU32,
    lacking: AtomicU32,
}

impl Engine for Bare {
    type Work = Arc<Job>;
    type Read = (Arc<Job>, u64);
    type Live = ();
    type Scratch = ();

    fn open(&self, pos: u64, cx: &mut Cx<Self>) {
        self.run(Arc::new(Job { pos, stage: AtomicU32::new(0), lacking: AtomicU32::new(0) }), cx);
    }

    fn run(&self, job: Arc<Job>, cx: &mut Cx<Self>) {
        let at = job.stage.load(Relaxed) as usize;
        let stage = &self.plan.stages[at];
        for &cost in &stage.costs {
            spin(cost);
        }
        for &bytes in &stage.inside {
            let span = self.plan.shape.span(job.pos, bytes);
            cx.stats.reads += 1;
            cx.stats.bytes += span.end - span.start;
        }
        // Without a key a dictionary cannot be shared: the first batch of a group makes it, and the
        // others do not wait for it.
        let makes = self.plan.shape == Shape::Dict && job.pos % 8 == 0;
        if stage.reads.is_empty() {
            for cell in self.plan.cells.iter().filter(|_| makes) {
                spin(cell.cost);
            }
            cx.out.push((job.pos, 0));
            return;
        }
        let cells = if makes && at == 0 { 4 } else { 0 };
        job.stage.store(at as u32 + 1, Relaxed);
        job.lacking.store(stage.reads.len() as u32 + cells, Relaxed);
        let column = stage.reads.iter().map(|&bytes| self.plan.shape.span(job.pos, bytes));
        let cell = (0..cells).map(|field| self.plan.shape.span(job.pos / 8, Bytes::Cell(field)));
        for span in column.chain(cell) {
            cx.io.push((Arc::clone(&job), span.end - span.start));
        }
    }

    fn issue(&self, read: Self::Read, cx: &mut Cx<Self>) {
        cx.fly.push(read);
    }

    fn land(&self, (job, bytes): Self::Read, cx: &mut Cx<Self>) {
        cx.stats.reads += 1;
        cx.stats.bytes += bytes;
        if job.lacking.fetch_sub(1, AcqRel) == 1 {
            cx.stats.wakes += 1;
            cx.cpu.push(job);
        }
    }
}
