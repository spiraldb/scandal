//! Run a scan over objects in memory on one thread, which steps the workers in turn and does the reads.
#![allow(dead_code)]
use std::ops::Range;
use std::sync::Arc;

use scandal::plan::{AggRequest, Emit};
use scandal_next::plan::Plan;
use scandal_next::scan::{Bank, Batch, Config, Engine, LinkEstimate, Progress, Query, Scan, TopK, Wanted};
use scandal_next::seam::core::Name;
use scandal_next::seam::{Bytes, Object};
use vortex_array::ExecutionCtx;
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::scalar::Scalar;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};
use vortex_expr::Expression;
use vortex_session::VortexSession;

#[derive(Default)]
pub struct Setup<'a> {
    pub sources: Vec<Object>,
    /// One if zero.
    pub workers: usize,
    /// No limit if zero.
    pub batch: usize,
    pub top_k: Option<TopK>,
    pub link: Option<LinkEstimate>,
    /// Which of so many reads lands next. Without it each lands before the next step.
    pub pick: Option<&'a mut dyn FnMut(usize) -> usize>,
    pub seen: Option<&'a mut dyn FnMut(&Batch)>,
}

pub fn one(name: &[u8]) -> Vec<Object> { vec![Object { name: name.to_vec(), revision: vec![] }] }

#[derive(Default)]
pub struct Answer { pub batches: Vec<Batch>, pub reads: u64, pub bytes: u64 }

pub fn scan(
    plan: Arc<Plan>, query: Query, session: &VortexSession, mut setup: Setup<'_>,
    mut fetch: impl FnMut(Name<'_>, Range<u64>) -> VortexResult<ByteBuffer>,
) -> VortexResult<Answer> {
    let (send, reads) = std::sync::mpsc::channel();
    let mut config = Config::new(session.clone());
    config.engine = Engine::Cursor;
    config.workers = setup.workers.max(1);
    if setup.batch > 0 { config.batch_rows = setup.batch }
    config.top_k = setup.top_k;
    if let Some(link) = setup.link { config.link = link }
    config.objects = std::mem::take(&mut setup.sources);
    config.bank = Some(Bank::new(1 << 30, 128, move |packet| { let _ = send.send(packet); }));
    let workers = config.workers;
    let scan = Scan::open(plan, query, config)?;
    let mut workers: Vec<_> = (0..workers).map(|_| scan.worker()).collect();
    let mut flying = vec![];
    let mut answer = Answer::default();
    loop {
        let (mut done, mut moved) = (0, false);
        for worker in &mut workers {
            match worker.step(|| 0, 0)? {
                Progress::Output(batch) => {
                    if let Some(seen) = &mut setup.seen { seen(&batch) }
                    answer.batches.push(batch);
                    moved = true;
                }
                Progress::Continue => moved = true,
                Progress::Idle => {}
                Progress::Done => done += 1,
                Progress::Reads(_) => unreachable!("a scan with a bank hands out no reads"),
            }
            flying.extend(reads.try_iter().flatten());
            while !flying.is_empty() {
                let next = match &mut setup.pick { Some(pick) => pick(flying.len()), None => 0 };
                let read = flying.swap_remove(next).take(0);
                let span = read.span().bytes.clone();
                (answer.reads, answer.bytes) = (answer.reads + 1, answer.bytes + (span.end - span.start));
                let bytes = fetch(read.name(), span).map(Bytes);
                read.complete(bytes, 0);
                moved = true;
                // The others land after more steps, if the test chooses the order.
                if setup.pick.is_some() { break }
            }
        }
        if done == workers.len() { return Ok(answer) }
        if !moved { return Err(vortex_err!("the scan stalled")) }
    }
}

/// The final values of aggregates over files, and the reads of each file.
pub fn reduce(plan: Arc<Plan>, session: &VortexSession, files: &[impl AsRef<[u8]>],
              name: impl Fn(usize) -> Vec<u8>, requests: Vec<AggRequest>, filter: Option<Expression>) -> (Vec<Scalar>, Vec<usize>) {
    let mut states: Vec<_> = requests.iter().map(|r| r.func().accumulator(&r.input_dtype()).unwrap()).collect();
    let filter = filter.map(|f| f.bind(plan.dtype()).unwrap());
    let query = Query { rows: None, filter, emit: Emit::scalar_aggregate(requests), ordered: true, wanted: Wanted::All };
    let sources: Vec<_> = (0..files.len()).map(|i| Object { name: name(i), revision: vec![] }).collect();
    let mut reads = vec![0; files.len()];
    let setup = Setup { sources: sources.clone(), pick: Some(&mut |n| n - 1), ..Default::default() };
    let out = scan(plan, query, session, setup, |name, span| {
        let i = sources.iter().position(|o| o.name == name.object && o.revision == name.revision)
            .expect("object outside the test snapshot");
        reads[i] += 1;
        Ok(ByteBuffer::copy_from(&files[i].as_ref()[span.start as usize..span.end as usize]))
    }).unwrap();
    let mut ctx = ExecutionCtx::new(session.clone());
    for batch in out.batches {
        let array = batch.array.execute::<StructArray>(&mut ctx).unwrap();
        for (i, state) in states.iter_mut().enumerate() {
            state.combine_partials(&array.unmasked_field(i).execute_scalar(0, &mut ctx).unwrap()).unwrap();
        }
    }
    (states.iter_mut().map(|s| s.finish().unwrap()).collect(), reads)
}
