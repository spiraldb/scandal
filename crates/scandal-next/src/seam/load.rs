//! One bind-time value, read before there is a scan: the footer of a file or the listing of a table.
//! It asks for the whole dependency graph at once, joins adjacent bytes, and refills the free read
//! slots as replies arrive.

use std::cell::RefCell;
use std::ops::Range;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, mpsc};
use std::thread;

use rustc_hash::FxHashSet;
use vortex_array::ExecutionCtx;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use super::Object;
use crate::lattice::cursor::Arrived;
use crate::plan::{AnyCell, Cell, Need, Span, Value};

#[cfg(test)]
mod tests;

type Reply = (Span, VortexResult<ByteBuffer>);

/// Load an individual cell with a synchronous reader of numbered spans.
pub fn load<T: Send + Sync + 'static>(
    root: &Cell<T>, session: &VortexSession, mut read: impl FnMut(Span) -> VortexResult<ByteBuffer>,
) -> VortexResult<Arc<T>> {
    Bind::new(root.erase(), None).run(session, 1, |spans| Ok(spans.into_iter().map(|span| fetch(span, &mut read)).collect()))
}

/// Open a table over the host's pinned objects. The host supplies the number
/// of simultaneous blocking reads it accepts. All calls end inside this bind.
pub fn load_many<T: Send + Sync + 'static>(
    root: &Cell<T>, session: &VortexSession, objects: &[Object], slots: usize,
    read: impl Fn(Span) -> VortexResult<ByteBuffer> + Sync,
) -> VortexResult<Arc<T>> {
    vortex_ensure!(slots > 0, "bind needs a read slot");
    let bind = Bind::new(root.erase(), Some(objects));
    thread::scope(|scope| {
        let (send, replies) = mpsc::channel();
        let mut idle = Vec::new();
        let mut workers = Vec::<mpsc::Sender<Span>>::new();
        bind.run(session, slots, |spans| {
            // A single outstanding read needs no helper thread.
            if workers.len() == idle.len() && spans.len() == 1 {
                return Ok(spans.into_iter().map(|span| fetch(span, &read)).collect())
            }
            for span in spans {
                let worker = match idle.pop() {
                    Some(worker) => worker,
                    None => {
                        let id = workers.len();
                        let (tx, rx) = mpsc::channel();
                        let (read, send) = (&read, send.clone());
                        thread::Builder::new().spawn_scoped(scope, move || {
                            while let Ok(span) = rx.recv() {
                                if send.send((id, fetch(span, read))).is_err() { break }
                            }
                        })?;
                        workers.push(tx);
                        id
                    }
                };
                workers[worker].send(span).map_err(|_| vortex_err!("bind reader left"))?;
            }
            let first = replies.recv().map_err(|_| vortex_err!("bind readers left"))?;
            Ok(std::iter::once(first).chain(replies.try_iter()).map(|(worker, reply)| {
                idle.push(worker);
                reply
            }).collect())
        })
    })
}

fn fetch(span: Span, read: impl FnOnce(Span) -> VortexResult<ByteBuffer>) -> Reply {
    let result = catch_unwind(AssertUnwindSafe(|| read(span))).unwrap_or_else(|_| Err(vortex_err!("reader panicked")));
    (span, result.and_then(|bytes| {
        vortex_ensure!(bytes.len() == span.len as usize, "short read of {} bytes", bytes.len());
        Ok(bytes)
    }))
}

struct Bind<'a> { cells: Vec<Arc<dyn AnyCell>>, objects: Option<&'a [Object]> }

/// What has landed, without overlaps.
#[derive(Default)]
struct Landed(Vec<(Span, ByteBuffer)>);

fn end(span: &Span) -> u64 { span.offset + u64::from(span.len) }

impl Landed {
    fn get(&self, span: Span) -> Option<ByteBuffer> {
        let mut parts = vec![];
        let mut at = span.offset;
        while at < end(&span) {
            let (piece, bytes) = self.0.iter().find(|(s, _)| s.object == span.object && (s.offset..end(s)).contains(&at))?;
            let stop = end(piece).min(end(&span));
            parts.push(bytes.slice_unaligned((at - piece.offset) as usize..(stop - piece.offset) as usize));
            at = stop;
        }
        if parts.len() == 1 { return parts.pop() }
        Some(ByteBuffer::from(parts.iter().flat_map(|part| part.iter().copied()).collect::<Vec<_>>()))
    }
}

/// The bytes that are missing and not on their way, with adjacent ones joined.
fn union(mut missing: Vec<Span>, known: &[Span]) -> Vec<Span> {
    missing.sort_unstable();
    let mut out = Vec::<Span>::new();
    for span in missing {
        let mut free: Vec<Range<u64>> = vec![span.offset..end(&span)];
        for k in known.iter().chain(&out).filter(|k| k.object == span.object) {
            free = free.into_iter().flat_map(|r| [r.start..r.end.min(k.offset), r.start.max(end(k))..r.end]).filter(|r| !r.is_empty()).collect();
        }
        for r in free {
            let len = (r.end - r.start) as u32;
            match out.last_mut() {
                Some(last) if last.object == span.object && end(last) == r.start && last.len.checked_add(len).is_some() => last.len += len,
                _ => out.push(Span { object: span.object, offset: r.start, len }),
            }
        }
    }
    out
}

impl<'a> Bind<'a> {
    fn new(root: Arc<dyn AnyCell>, objects: Option<&'a [Object]>) -> Self {
        // Children first, so that a failure is the failure of the cell that made it.
        fn visit(cell: Arc<dyn AnyCell>, seen: &mut FxHashSet<usize>, cells: &mut Vec<Arc<dyn AnyCell>>) {
            if !seen.insert(Arc::as_ptr(&cell).cast::<()>() as usize) { return }
            for need in cell.inputs() {
                if let Need::Value(child) = need { visit(child.clone(), seen, cells) }
            }
            cells.push(cell);
        }
        let mut cells = vec![];
        visit(root, &mut FxHashSet::default(), &mut cells);
        Self { cells, objects }
    }

    fn name(&self, object: Option<u32>) -> String {
        object.and_then(|i| self.objects?.get(i as usize)).map_or_else(|| "bind".into(), |o| String::from_utf8_lossy(&o.name).into_owned())
    }

    fn run<T: Send + Sync + 'static>(
        &self, session: &VortexSession, slots: usize, mut exchange: impl FnMut(Vec<Span>) -> VortexResult<Vec<Reply>>,
    ) -> VortexResult<Arc<T>> {
        let ctx = ExecutionCtx::new(session.clone());
        let landed = RefCell::new(Landed::default());
        let read = |span| landed.borrow().get(span);
        let scope = Default::default();
        let seen = Arrived::new(&read, &ctx, &scope);
        let mut flying = Vec::<Span>::new();
        loop {
            let mut root: Option<Value> = None;
            let mut missing = vec![];
            for cell in &self.cells {
                let object = cell.inputs().iter().find_map(|need| match need { Need::Bytes(span) => Some(span.object), Need::Value(_) => None });
                root = catch_unwind(AssertUnwindSafe(|| seen.value(cell))).unwrap_or_else(|_| Err(vortex_err!("a parser panicked")))
                    .map_err(|e| vortex_err!("{}: {e}", self.name(object)))?;
                missing.extend(seen.missing.take());
            }
            if let Some(value) = root { return value.downcast().map_err(|_| vortex_err!("wrong bind result type")) }
            if let Some(objects) = self.objects && let Some(span) = missing.iter().find(|span| span.object as usize >= objects.len()) {
                vortex_bail!("unknown object {}", span.object)
            }
            let known: Vec<_> = landed.borrow().0.iter().map(|(span, _)| *span).chain(flying.iter().copied()).collect();
            let mut wave = union(missing, &known);
            wave.truncate(slots - flying.len());
            flying.extend(&wave);
            for (span, result) in exchange(wave)? {
                flying.retain(|s| *s != span);
                let bytes = result.map_err(|e| vortex_err!("{} {span:?}: {e}", self.name(Some(span.object))))?;
                landed.borrow_mut().0.push((span, bytes));
            }
        }
    }
}
