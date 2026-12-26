//! One bind-time value. A single sealed region asks the entire required
//! dependency graph. The core joins adjacent spans, holds prior inputs
//! through More and refills the host's read slots as replies arrive.

use std::ops::Range;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex, mpsc};
use std::task::Poll;
use std::thread;

use rustc_hash::FxHashMap;
use scandal_next_core::{Bank, Config, Scan, Turned, Worker};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexError, VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use super::{Bytes, Engine, Object, Rows};
use super::core::{Ask, Failure, Frontier, Input, Inputs, Layout, Made, Name, Node,
    Recipes, Region, Selection, Source, Span, Standings, Step, Taken, Value, Work};
use crate::plan::{self, AnyCell, Cell, Need};

#[cfg(test)]
mod tests;

/// A read of this bind. The exchange takes each as it leaves the queue.
type Request = Taken<Engine>;
type Reply = (Request, VortexResult<Bytes>);

/// Load an individual cell with a synchronous reader of numbered spans.
pub fn load<T: Send + Sync + 'static>(
    root: &Cell<T>, session: &VortexSession, mut read: impl FnMut(plan::Span) -> VortexResult<ByteBuffer>,
) -> VortexResult<Arc<T>> {
    let bind = Bind::new(root.erase(), session, None)?;
    bind.run(1, |reads| {
        Ok(reads.into_iter().map(|request| bind.fetch(request, &mut read)).collect())
    })
}

/// Open a table over the host's pinned objects. The host supplies the number
/// of simultaneous blocking reads it accepts. All calls end inside this bind.
pub fn load_many<T: Send + Sync + 'static>(
    root: &Cell<T>, session: &VortexSession, objects: &[Object], slots: usize,
    read: impl Fn(plan::Span) -> VortexResult<ByteBuffer> + Sync,
) -> VortexResult<Arc<T>> {
    vortex_ensure!(slots > 0, "bind needs a read slot");
    let bind = Bind::new(root.erase(), session, Some(objects))?;
    thread::scope(|scope| {
        let (send, replies) = mpsc::channel();
        let mut idle = Vec::new();
        let mut workers = Vec::<mpsc::Sender<Request>>::new();
        bind.run(slots, |reads| {
            // A single outstanding read needs no helper thread.
            if workers.len() == idle.len() && reads.len() == 1 {
                return Ok(reads.into_iter().map(|r| bind.fetch(r, &read)).collect())
            }
            for request in reads {
                let worker = match idle.pop() {
                    Some(worker) => worker,
                    None => {
                        let id = workers.len();
                        let (tx, rx) = mpsc::channel();
                        let (bind, read, send) = (&bind, &read, send.clone());
                        thread::Builder::new().spawn_scoped(scope, move || {
                            while let Ok(request) = rx.recv() {
                                if send.send((id, bind.fetch(request, read))).is_err() { break }
                            }
                        })?;
                        workers.push(tx);
                        id
                    }
                };
                workers[worker].send(request).map_err(|_| vortex_err!("bind reader left"))?;
            }
            vortex_ensure!(workers.len() != idle.len(), "Stuck: no outstanding bind reads");
            let first = replies.recv().map_err(|_| vortex_err!("bind readers left"))?;
            Ok(std::iter::once(first).chain(replies.try_iter()).map(|(worker, reply)| {
                idle.push(worker);
                reply
            }).collect())
        })
    })
}

// Each object number refers to one pinned handle for this bind. Callers
// without a catalogue use the numbers themselves as bind-local names.
struct Bind<'a> {
    session: &'a VortexSession,
    cells: Vec<Arc<dyn AnyCell>>,
    slots: FxHashMap<usize, u32>,
    objects: FxHashMap<u32, Object>,
    numbers: FxHashMap<Source, u32>,
}

fn address(cell: &Arc<dyn AnyCell>) -> usize { Arc::as_ptr(cell).cast::<()>() as usize }

impl<'a> Bind<'a> {
    fn new(root: Arc<dyn AnyCell>, session: &'a VortexSession, objects: Option<&[Object]>) -> VortexResult<Self> {
        let mut bind = Self { session, cells: vec![], slots: FxHashMap::default(),
            objects: FxHashMap::default(), numbers: FxHashMap::default() };
        bind.visit(root)?;
        match objects {
            Some(objects) => for (i, file) in objects.iter().enumerate() {
                bind.objects.insert(i.try_into()?, Object { name: file.name.clone(), revision: file.revision.clone() });
            },
            None => {
                let mut number = |i: u32| {
                    bind.objects.entry(i).or_insert_with(|| Object { name: format!("object {i}").into_bytes(), revision: vec![] });
                };
                number(0);
                for cell in &bind.cells {
                    for need in cell.inputs() {
                        if let Need::Bytes(s) = need { number(s.object); }
                    }
                }
            }
        }
        for (&i, file) in &bind.objects {
            bind.numbers.insert(Source::new(&file.name, &file.revision), i);
        }
        Ok(bind)
    }

    // Allocation identity wires references only. Work is keyed by declaration.
    fn visit(&mut self, cell: Arc<dyn AnyCell>) -> VortexResult<()> {
        if self.slots.contains_key(&address(&cell)) { return Ok(()) }
        for need in cell.inputs() {
            if let Need::Value(child) = need { self.visit(child.clone())?; }
        }
        self.slots.insert(address(&cell), self.cells.len().try_into()?);
        self.cells.push(cell);
        Ok(())
    }

    fn scope(&self) -> VortexResult<super::core::Scope<Engine>> {
        let node = Node::root(b"bind");
        let mut layout = Layout::new(0, node.id(), 0..1);
        let sources = self.objects.iter().map(|(&i, file)| {
            (i, layout.source(Name { object: &file.name, revision: &file.revision }))
        }).collect();
        let recipes = Cells { cells: self.cells.clone(), session: self.session.clone(), sources };
        for cell in &self.cells {
            let (mut inputs, mut spans) = (vec![], vec![]);
            for need in cell.inputs() {
                match need {
                    Need::Bytes(s) => spans.push(recipes.span(*s)?),
                    Need::Value(v) => inputs.push(Input { scope: 0, slot: self.slots[&address(v)], required: true }),
                }
            }
            layout.slot(Work::Cell(node.declare()), 0..1, &inputs, &spans);
        }
        layout.seal();
        Ok(layout.with(Box::new(recipes)))
    }

    fn fetch(&self, request: Request, read: impl FnOnce(plan::Span) -> VortexResult<ByteBuffer>) -> Reply {
        let span = request.span();
        let result = (|| {
            let s = plan::Span { object: self.numbers[&span.source], offset: span.bytes.start, len: span.len().try_into()? };
            catch_unwind(AssertUnwindSafe(|| read(s))).map_err(|_| vortex_err!("reader panicked"))?.map(Bytes)
        })().map_err(|e: VortexError| vortex_err!("{} {:?}: {e}", String::from_utf8_lossy(request.name().object), span.bytes));
        (request, result)
    }

    fn failure(&self, failure: Failure<Engine>) -> VortexError {
        let object = match &failure {
            Failure::Short(span) | Failure::Dropped(span) => self.numbers.get(&span.source).copied(),
            Failure::EmptyMore(Work::Cell(decl)) => self.object(decl.index()),
            _ => None,
        };
        let file = object.or_else(|| (self.objects.len() == 1).then_some(0))
            .and_then(|i| self.objects.get(&i));
        let name = file.map_or_else(|| "bind".into(), |f| String::from_utf8_lossy(&f.name));
        match failure {
            Failure::Format(error) => vortex_err!("{name} Format: {error}"),
            other => vortex_err!("{name} {other:?}"),
        }
    }

    fn object(&self, slot: u32) -> Option<u32> {
        self.cells[slot as usize].inputs().iter().find_map(|n| match n {
            Need::Bytes(s) => Some(s.object),
            Need::Value(_) => None,
        })
    }

    fn run<T: Send + Sync + 'static>(
        &self, slots: usize, mut exchange: impl FnMut(Vec<Request>) -> VortexResult<Vec<Reply>>,
    ) -> VortexResult<Arc<T>> {
        // The device of this bind: what the bank submits waits here for the next exchange.
        let submitted = Arc::new(parking_lot::Mutex::new(vec![]));
        let queue = Arc::clone(&submitted);
        let bank = Arc::new(Mutex::new(Bank::new(usize::MAX, slots, move |reads| queue.lock().extend(reads))));
        let scan = Scan::open(self, bank, Config::default());
        let mut worker = Worker::new(0);
        loop {
            if let Poll::Ready(item) = scan.next(0) {
                let batch = item.ok_or_else(|| vortex_err!("bind closed without a result"))?
                    .map_err(|failure| self.failure(failure))?;
                return batch.value.downcast_ref::<plan::Value>().and_then(|v| v.clone().downcast().ok())
                    .ok_or_else(|| vortex_err!("wrong bind result type"));
            }
            let turned = scan.turn(&mut worker, &|| 0);
            let take = || std::mem::take(&mut *submitted.lock()).into_iter().map(|r: super::core::Read<Engine>| r.take(0)).collect::<Vec<_>>();
            let mut reads = take();
            if reads.is_empty() && !matches!(turned, Turned::Idle) { continue }
            loop {
                let replies = exchange(reads)?;
                vortex_ensure!(!replies.is_empty(), "Stuck: no outstanding bind reads");
                Taken::complete_all(replies, 0);
                reads = take();
                if reads.is_empty() { break }
            }
        }
    }
}

enum Phase { Enter, Ask, Wait }

impl Frontier<Engine> for Bind<'_> {
    type Facts = Phase;

    fn open(&self) -> (Range<u64>, Phase) { (0..1, Phase::Enter) }

    fn split(&self, _: &Region, _: Phase, _: u64) -> (Phase, Phase) { unreachable!("one cell") }

    fn next(&self, _: &Region, phase: &mut Phase, made: &[Made<'_, Engine>], _: &dyn Standings) -> Ask<Engine> {
        match phase {
            Phase::Enter => {
                *phase = Phase::Ask;
                self.scope().map_or_else(Ask::Fail, Ask::Enter)
            }
            Phase::Ask => {
                *phase = Phase::Wait;
                Ask::Slots((0..self.cells.len() as u32).map(|slot| (0, slot, Rows::all(0..1))).collect())
            }
            Phase::Wait => {
                for m in made {
                    if let Err(Failure::Format(error)) = m.value
                        && let Some(file) = self.object(m.slot).and_then(|i| self.objects.get(&i)) {
                        return Ask::Fail(vortex_err!("{}: {error}", String::from_utf8_lossy(&file.name)))
                    }
                    if m.value.is_err() || m.slot as usize + 1 == self.cells.len() {
                        return Ask::Close(Rows::all(0..1), Some((0, m.slot)))
                    }
                }
                Ask::Wait
            }
        }
    }
}

struct Cells {
    session: VortexSession,
    cells: Vec<Arc<dyn AnyCell>>,
    sources: FxHashMap<u32, Source>,
}

impl Cells {
    fn span(&self, span: plan::Span) -> VortexResult<Span> {
        let source = self.sources.get(&span.object).ok_or_else(|| vortex_err!("unknown object {}", span.object))?;
        let end = span.offset.checked_add(span.len.into()).ok_or_else(|| vortex_err!("overflow in {span:?}"))?;
        Ok(Span::new(*source, span.offset..end))
    }
}

impl Recipes<Engine> for Cells {
    fn run(&self, slot: u32, inputs: Inputs<'_, Engine>) -> VortexResult<Step> {
        let cell = &self.cells[slot as usize];
        let mut bytes = inputs.bytes.iter().map(|b| b.clone().input());
        let mut values = inputs.values.iter();
        let mut args = Vec::with_capacity(inputs.bytes.len() + inputs.values.len());
        for need in cell.inputs() {
            args.push(match need {
                Need::Bytes(_) => bytes.next().expect("one buffer per span"),
                Need::Value(_) => {
                    let value = values.next().copied().flatten().and_then(Value::downcast_ref::<plan::Value>)
                        .ok_or_else(|| vortex_err!("missing required cell"))?;
                    plan::Input::Value(value.clone())
                }
            });
        }
        args.extend(bytes);
        Ok(match cell.parse_in(&plan::Inputs(&args), Some(&self.session))? {
            plan::Step::Ready(value, weight) => Step::Ready(Value::new(value), weight),
            plan::Step::More(needs) => Step::More(needs.into_iter().map(|need| match need {
                Need::Bytes(span) => self.span(span),
                Need::Value(_) => vortex_bail!("More must name bytes"),
            }).collect::<VortexResult<_>>()?),
        })
    }
}
