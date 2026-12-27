//! One bind-time value, read before there is a scan: the footer of a file or the listing of a table.
//! A host steps it, asks for each read when it can start one, and hands over what lands. Nothing
//! here waits or runs on its own.

use crate::scan::{Memory, Read, paid};
use futures::{FutureExt, StreamExt, stream::FuturesUnordered};
use parking_lot::Mutex;
use scandal_next_core::work::Charge;
use std::marker::PhantomData;
use std::ops::Range;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Weak};

use rustc_hash::FxHashSet;
use vortex_array::ExecutionCtx;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexError, VortexResult, vortex_bail, vortex_err};
use vortex_session::VortexSession;

use super::Object;
use crate::execution::evaluation::{Arrived, Scope};
use crate::plan::{AnyCell, Cell, Need, Span};

#[cfg(test)]
mod tests;

/// Load an individual cell with a synchronous reader of numbered spans, one read at a time.
pub fn load<T: Send + Sync + 'static>(
    root: &Cell<T>,
    session: &VortexSession,
    read: impl FnMut(Span) -> VortexResult<ByteBuffer>,
) -> VortexResult<Arc<T>> {
    Load::new(root, session, &[]).run(read, || unreachable!("private unlimited bank"))
}

/// A value on its way, with every cell that it needs.
pub struct Load<T> {
    cells: Vec<Arc<dyn AnyCell>>,
    objects: Vec<Arc<Object>>,
    ctx: ExecutionCtx,
    bank: Arc<Memory>,
    wake: Arc<dyn Fn() + Send + Sync>,
    landed: Landed,
    scope: Scope,
    /// What the last step lacked, and what the host reads now.
    io: Arc<Mutex<Requests>>,
    value: PhantomData<fn() -> T>,
}

// Only a cacheable bind has transferable credit. A weak reference
// neither keeps a discarded input alive nor extends its charge.
type Transfer = Weak<Mutex<Option<Charge>>>;

#[derive(Default)]
struct Requests {
    wanted: Vec<Span>,
    flying: Vec<Span>,
    completed: Vec<(Span, VortexResult<ByteBuffer>)>,
    transfers: Option<Vec<(usize, Transfer)>>,
}

pub(crate) struct Bind {
    io: Weak<Mutex<Requests>>,
    credit: Charge,
    pub object: Option<Arc<Object>>,
}

impl Bind {
    pub(crate) fn finish(self, span: Span, result: Option<VortexResult<ByteBuffer>>) {
        let Some(io) = self.io.upgrade() else { return };
        let mut io = io.lock();
        io.flying.retain(|s| *s != span);
        match result {
            Some(Ok(bytes)) => {
                let bytes = if let Some(transfers) = &mut io.transfers {
                    let credit = Arc::new(Mutex::new(Some(self.credit)));
                    transfers.push((span.len as usize, Arc::downgrade(&credit)));
                    paid(bytes, credit)
                } else {
                    paid(bytes, self.credit)
                };
                io.completed.push((span, Ok(bytes)));
            }
            Some(Err(error)) => io.completed.push((span, Err(error))),
            None => io.wanted.push(span),
        }
    }
}

/// What has landed, without overlaps.
#[derive(Default)]
struct Landed(Vec<(Span, ByteBuffer)>);

fn end(span: &Span) -> u64 {
    span.offset + u64::from(span.len)
}

impl Landed {
    fn get(&self, span: Span) -> Option<ByteBuffer> {
        let mut parts = vec![];
        let mut at = span.offset;
        while at < end(&span) {
            let (piece, bytes) = self
                .0
                .iter()
                .find(|(s, _)| s.object == span.object && (s.offset..end(s)).contains(&at))?;
            let stop = end(piece).min(end(&span));
            parts.push(
                bytes.slice_unaligned((at - piece.offset) as usize..(stop - piece.offset) as usize),
            );
            at = stop;
        }
        if parts.len() == 1 {
            return parts.pop();
        }
        Some(ByteBuffer::from(
            parts
                .iter()
                .flat_map(|part| part.iter().copied())
                .collect::<Vec<_>>(),
        ))
    }
}

/// The bytes that are missing and not on their way, with adjacent ones joined.
#[expect(
    clippy::single_range_in_vec_init,
    reason = "One interval, including its boundaries, is the input."
)]
fn union(mut missing: Vec<Span>, known: &[Span]) -> Vec<Span> {
    missing.sort_unstable();
    let mut out = Vec::<Span>::new();
    for span in missing {
        let mut free: Vec<Range<u64>> = vec![span.offset..end(&span)];
        for k in known.iter().chain(&out).filter(|k| k.object == span.object) {
            free = free
                .into_iter()
                .flat_map(|r| [r.start..r.end.min(k.offset), r.start.max(end(k))..r.end])
                .filter(|r| !r.is_empty())
                .collect();
        }
        for r in free {
            let len = (r.end - r.start) as u32;
            match out.last_mut() {
                Some(last)
                    if last.object == span.object
                        && end(last) == r.start
                        && last.len.checked_add(len).is_some() =>
                {
                    last.len += len
                }
                _ => out.push(Span {
                    object: span.object,
                    offset: r.start,
                    len,
                }),
            }
        }
    }
    out
}

impl<T: Send + Sync + 'static> Load<T> {
    /// `objects` are those that the spans count. Without any, spans are not checked and errors name none.
    pub fn new(root: &Cell<T>, session: &VortexSession, objects: &[Object]) -> Self {
        Self::with_bank(root, session, objects, Memory::new(usize::MAX), || {})
    }

    /// Bind on a host bank. A load has one delivery, the root. Only
    /// its required inputs can borrow, one outstanding read at a time.
    /// Latch the wake before pulling if another scan can hold the bank.
    pub fn with_bank(
        root: &Cell<T>,
        session: &VortexSession,
        objects: &[Object],
        bank: Arc<Memory>,
        wake: impl Fn() + Send + Sync + 'static,
    ) -> Self {
        // Children first, so that a failure is the failure of the cell that made it.
        fn visit(
            cell: Arc<dyn AnyCell>,
            seen: &mut FxHashSet<usize>,
            cells: &mut Vec<Arc<dyn AnyCell>>,
        ) {
            if !seen.insert(Arc::as_ptr(&cell).cast::<()>() as usize) {
                return;
            }
            for need in cell.inputs() {
                if let Need::Value(child) = need {
                    visit(child.clone(), seen, cells)
                }
            }
            cells.push(cell);
        }
        let mut cells = vec![];
        visit(root.erase(), &mut FxHashSet::default(), &mut cells);
        Self {
            cells,
            objects: objects.iter().cloned().map(Arc::new).collect(),
            ctx: ExecutionCtx::new(session.clone()),
            bank,
            wake: Arc::new(wake),
            landed: Landed::default(),
            scope: Scope::default(),
            io: Default::default(),
            value: PhantomData,
        }
    }

    /// Parses what has landed. Without a value there is a read to ask for or one to wait for.
    pub fn step(&mut self) -> VortexResult<Option<Arc<T>>> {
        let completed = std::mem::take(&mut self.io.lock().completed);
        for (span, result) in completed {
            let bytes = result
                .and_then(|bytes| {
                    if bytes.len() == span.len as usize {
                        Ok(bytes)
                    } else {
                        Err(vortex_err!("short read of {} bytes", bytes.len()))
                    }
                })
                .map_err(|e| self.named(Some(span.object), &format!(" {span:?}"), e))?;
            self.landed.0.push((span, bytes));
        }
        let (landed, mut root, mut missing) = (&self.landed, None, vec![]);
        let read =
            |address: &crate::execution::evaluation::Address| landed.get(address.span).map(Ok);
        let seen = Arrived::new(&read, &self.ctx, &self.scope);
        for cell in &self.cells {
            root = catch_unwind(AssertUnwindSafe(|| seen.value(cell)))
                .unwrap_or_else(|_| Err(vortex_err!("a parser panicked")))
                .map_err(|e| {
                    let object = cell.inputs().iter().find_map(|need| match need {
                        Need::Bytes(span) => Some(span.object),
                        Need::Value(_) => None,
                    });
                    self.named(object, "", e)
                })?;
            missing.extend(seen.missing.take().into_iter().map(|address| address.span));
        }
        self.scope.keep(seen.cells.take());
        if let Some(value) = root {
            return value
                .downcast()
                .map(Some)
                .map_err(|_| vortex_err!("wrong bind result type"));
        }
        if !self.objects.is_empty()
            && let Some(span) = missing
                .iter()
                .find(|span| span.object as usize >= self.objects.len())
        {
            vortex_bail!("unknown object {}", span.object)
        }
        // A read can finish during parsing. Its result belongs to the next step.
        let mut io = self.io.lock();
        let known: Vec<_> = self
            .landed
            .0
            .iter()
            .map(|(span, _)| *span)
            .chain(io.flying.iter().copied())
            .chain(io.completed.iter().map(|(s, _)| *s))
            .collect();
        io.wanted = union(missing, &known);
        io.wanted.reverse();
        if io.wanted.is_empty() && io.flying.is_empty() && io.completed.is_empty() {
            vortex_bail!("a footer waits for nothing")
        }
        Ok(None)
    }

    /// The next read for a host that can start one now. Dropping it returns
    /// the request to this load. Completion errors surface on the next step.
    pub fn next_read(&mut self) -> Option<Read> {
        let mut io = self.io.lock();
        let span = *io.wanted.last()?;
        let credit = match self
            .bank
            .take(span.len as usize, io.flying.is_empty(), &self.wake)
        {
            Ok(credit) => credit,
            Err(waiter) => {
                drop(io);
                waiter.park();
                return None;
            }
        };
        io.wanted.pop();
        io.flying.push(span);
        Some(Read::bind(
            span,
            Bind {
                io: Arc::downgrade(&self.io),
                credit,
                object: self.objects.get(span.object as usize).cloned(),
            },
        ))
    }

    /// Offer a completed bind and its physical weight to a host cache.
    /// Only successful admission transfers the bill. If refused, retained
    /// buffers keep their original charge through the last view.
    pub fn run_cached(
        self,
        read: impl FnMut(Span) -> VortexResult<ByteBuffer>,
        wait: impl FnMut() -> VortexResult<()>,
        admit: impl FnOnce(&Arc<T>, usize) -> VortexResult<bool>,
    ) -> VortexResult<Arc<T>> {
        let io = Arc::clone(&self.io);
        io.lock().transfers = Some(vec![]);
        let value = self.run(read, wait)?;
        let transfers = io.lock().transfers.take().unwrap();
        let weight = transfers.iter().map(|(bytes, _)| bytes).sum();
        if admit(&value, weight)? {
            for (_, credit) in transfers {
                if let Some(credit) = credit.upgrade() {
                    let refund = credit.lock().take();
                    drop(refund);
                }
            }
        }
        Ok(value)
    }

    /// To the end on this thread, for a host that reads where it stands.
    /// The host must latch the wake passed to with_bank, even when it
    /// precedes wait. Returning an error from wait interrupts the bind.
    pub fn run(
        mut self,
        mut read: impl FnMut(Span) -> VortexResult<ByteBuffer>,
        mut wait: impl FnMut() -> VortexResult<()>,
    ) -> VortexResult<Arc<T>> {
        self.drive(async |load| {
            let mut progress = false;
            while let Some(request) = load.next_read() {
                progress = true;
                let result = read(request.span());
                let failed = result.is_err();
                request.complete(0, result);
                if failed {
                    break;
                }
            }
            if progress { Ok(()) } else { wait() }
        })
        .now_or_never()
        .expect("synchronous load")
    }

    pub async fn run_async<R, W>(
        mut self,
        mut read: impl FnMut(Span) -> R,
        mut wait: impl FnMut() -> W,
    ) -> VortexResult<Arc<T>>
    where
        R: Future<Output = VortexResult<ByteBuffer>>,
        W: Future<Output = ()>,
    {
        let mut reads = FuturesUnordered::new();
        self.drive(async |load| {
            while let Some(request) = load.next_read() {
                let future = read(request.span());
                reads.push(async move { request.complete(0, future.await) });
            }
            if reads.next().await.is_none() {
                wait().await;
            }
            Ok(())
        })
        .await
    }

    async fn drive(
        &mut self,
        mut advance: impl AsyncFnMut(&mut Self) -> VortexResult<()>,
    ) -> VortexResult<Arc<T>> {
        loop {
            if let Some(value) = self.step()? {
                return Ok(value);
            }
            advance(self).await?;
        }
    }

    fn named(&self, object: Option<u32>, place: &str, e: VortexError) -> VortexError {
        let name = object
            .and_then(|i| self.objects.get(i as usize))
            .map_or_else(
                || "bind".into(),
                |o| String::from_utf8_lossy(&o.name).into_owned(),
            );
        vortex_err!("{name}{place}: {e}")
    }
}

impl<T> Drop for Load<T> {
    fn drop(&mut self) {
        self.bank.handoff(&self.wake);
    }
}
