//! One bind-time value, read before there is a scan: the footer of a file or the listing of a table.
//! A host steps it, asks for each read when it can start one, and hands over what lands. Nothing
//! here waits or runs on its own.

use super::Bytes;
use crate::scan::{Memory, Read};
use futures::{StreamExt, stream::FuturesUnordered};
use parking_lot::Mutex;
use scandal_next_core::work::Charge;
use std::marker::PhantomData;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Weak};

use vortex_array::ExecutionCtx;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexError, VortexResult, vortex_bail, vortex_err};
use vortex_session::VortexSession;

use super::Object;
use crate::decode::scope::Source;
use crate::execution::evaluation::{Arrived, Scope};
use crate::plan::{AnyCell, Cell, Span};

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
    root: Arc<dyn AnyCell>,
    ctx: ExecutionCtx,
    bank: Arc<Memory>,
    wake: Arc<dyn Fn() + Send + Sync>,
    landed: Landed,
    missing: Vec<Span>,
    scope: Scope,
    /// What the last step lacked, and what the host reads now.
    io: Arc<Mutex<Requests>>,
    value: PhantomData<fn() -> T>,
}

#[derive(Default)]
struct Requests {
    flying: Vec<Span>,
    completed: Vec<(Span, VortexResult<Bytes>)>,
}

type Timing = (Arc<scandal_next_core::Link>, fn() -> u64, u64);

pub(crate) struct Bind {
    io: Weak<Mutex<Requests>>,
    credit: Charge,
    pub object: Option<Arc<Object>>,
    timing: Option<Timing>,
}

impl Bind {
    pub(crate) fn finish(self, span: Span, result: Option<VortexResult<ByteBuffer>>) {
        if let Some((link, clock, start)) = self.timing
            && matches!(result, Some(Ok(_)))
        {
            link.land(span.len.into(), start, clock());
        }
        let Some(io) = self.io.upgrade() else { return };
        let mut io = io.lock();
        io.flying.retain(|s| *s != span);
        let Some(result) = result else { return };
        match result {
            Ok(bytes) => {
                let bytes = Bytes::charged(bytes, self.credit);
                io.completed.push((span, Ok(bytes)));
            }
            Err(error) => io.completed.push((span, Err(error))),
        }
    }
}

/// What has landed, without overlaps.
#[derive(Default)]
struct Landed(Vec<(Span, Bytes)>);

fn end(span: &Span) -> u64 {
    span.offset + u64::from(span.len)
}

impl Landed {
    fn get(&self, span: Span) -> Option<Bytes> {
        let mut parts = vec![];
        let mut at = span.offset;
        while at < end(&span) {
            let (piece, bytes) = self
                .0
                .iter()
                .find(|(s, _)| s.object == span.object && (s.offset..end(s)).contains(&at))?;
            let stop = end(piece).min(end(&span));
            parts.push(bytes.slice((at - piece.offset) as usize..(stop - piece.offset) as usize));
            at = stop;
        }
        Some(Bytes::concat(&parts))
    }
}

// Walk the logical needs in address order. Stop at the first gap,
// including one introduced by a landing since the parser ran.
fn first(missing: &[Span], mut known: Vec<Span>) -> Option<Span> {
    known.sort_unstable();
    let mut paid = known.into_iter().peekable();
    let mut needs = missing.iter().peekable();
    while let Some(span) = needs.next() {
        let object = span.object;
        let mut start = span.offset;
        let mut stop = end(span);
        while let Some(s) = needs.next_if(|s| s.object == object && s.offset <= stop) {
            stop = stop.max(end(s));
        }
        // Keep the covering span until the next need has passed its end.
        while let Some(k) = paid.peek() {
            if k.object > object || k.object == object && k.offset > start {
                if k.object == object {
                    stop = stop.min(k.offset);
                }
                break;
            }
            if k.object == object {
                start = start.max(end(k));
                if start >= stop {
                    break;
                }
            }
            paid.next();
        }
        if start < stop {
            let len = (stop - start).min(u32::MAX.into()) as u32;
            return Some(Span { object, offset: start, len });
        }
    }
    None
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
        let mut scope = Scope::default();
        scope.names.add((0..).zip(objects.iter().cloned()));
        Self {
            root: root.erase(),
            ctx: ExecutionCtx::new(session.clone()),
            bank,
            wake: Arc::new(wake),
            landed: Landed::default(),
            missing: vec![],
            scope,
            io: Default::default(),
            value: PhantomData,
        }
    }

    pub fn with_store(
        self,
        store: Option<Arc<crate::values::Store>>,
        link: scandal_next_core::Estimate,
        clock: fn() -> u64,
        pinned: crate::files::Pins,
    ) -> Self {
        self.with_link(
            store,
            Arc::new(scandal_next_core::Link::new(link)),
            clock,
            pinned,
        )
    }

    /// Keep the observations from discovery available to the host.
    pub fn with_link(
        mut self,
        store: Option<Arc<crate::values::Store>>,
        link: Arc<scandal_next_core::Link>,
        clock: fn() -> u64,
        pinned: crate::files::Pins,
    ) -> Self {
        self.scope.store = store;
        self.scope.link = Some(link);
        self.scope.clock = clock;
        if !pinned.is_empty() {
            self.scope.names = crate::scan::Sources::Pinned(pinned);
        }
        self
    }

    /// Bytes already fetched to identify the object. Keep the original
    /// transfer sample instead of timing a second, in-memory delivery.
    pub async fn supply<W: Future<Output = ()>>(
        &mut self,
        span: Span,
        bytes: ByteBuffer,
        mut wait: impl FnMut() -> W,
    ) {
        let credit = loop {
            match self.bank.take(bytes.len(), true, &self.wake) {
                Ok(credit) => break credit,
                Err(waiter) => {
                    waiter.park();
                    wait().await;
                }
            }
        };
        self.io
            .lock()
            .completed
            .push((span, Ok(Bytes::charged(bytes, credit))));
    }

    /// Parses what has landed. Without a value there is a read to ask for or one to wait for.
    pub fn step(&mut self) -> VortexResult<Option<Arc<T>>> {
        self.missing.clear();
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
        let read = |address: &crate::execution::evaluation::Address| {
            let span = address.span;
            let mut bytes = self.landed.get(span)?;
            let trips = self
                .landed
                .0
                .iter()
                .filter(|(s, _)| s.object == span.object && s.len > 0)
                .map(|(s, _)| {
                    end(s)
                        .min(end(&span))
                        .saturating_sub(s.offset.max(span.offset)) as f64
                        / s.len as f64
                })
                .sum();
            bytes.1 = trips;
            Some(Ok(bytes))
        };
        let seen = Arrived::new(&read, &self.ctx, &self.scope);
        let root = catch_unwind(AssertUnwindSafe(|| seen.value(&self.root)))
            .unwrap_or_else(|_| Err(vortex_err!("a parser panicked")))
            .map_err(|e| self.named(seen.parsing.get(), "", e))?;
        let missing: Vec<_> = seen
            .missing
            .take()
            .into_iter()
            .map(|address| address.span)
            .collect();
        self.scope.keep(seen.cells.take());
        if let Some(value) = root {
            return value
                .downcast()
                .map(Some)
                .map_err(|_| vortex_err!("wrong bind result type"));
        }
        if let Some(span) = missing
            .iter()
            .find(|span| matches!(self.scope.names.source(span.object), Source::Missing(_)))
        {
            vortex_bail!("unknown object {}", span.object)
        }
        self.missing = missing;
        self.missing.sort_unstable();
        if self.missing.is_empty() {
            let io = self.io.lock();
            if io.flying.is_empty() && io.completed.is_empty() {
                vortex_bail!("a footer waits for nothing")
            }
        }
        Ok(None)
    }

    /// Only the caller about to start a read joins and pays for it.
    /// Dropping a read uncovers its logical inputs again.
    pub fn next_read(&mut self) -> Option<Read> {
        if self.missing.is_empty() { return None; }
        let timing = self.scope.link.clone()
            .map(|link| (link, self.scope.clock, (self.scope.clock)()));
        let mut io = self.io.lock();
        let known = self.landed.0.iter().map(|(span, _)| *span)
            .chain(io.flying.iter().copied())
            .chain(io.completed.iter().map(|(s, _)| *s))
            .collect();
        let span = first(&self.missing, known)?;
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
        io.flying.push(span);
        Some(Read::bind(
            span,
            Bind {
                timing,
                io: Arc::downgrade(&self.io),
                credit,
                object: self.object(span.object),
            },
        ))
    }

    /// To the end on this thread, for a host that reads where it stands.
    /// The host must latch the wake passed to with_bank, even when it
    /// precedes wait. Returning an error from wait interrupts the bind.
    pub fn run(
        mut self,
        mut read: impl FnMut(Span) -> VortexResult<ByteBuffer>,
        mut wait: impl FnMut() -> VortexResult<()>,
    ) -> VortexResult<Arc<T>> {
        loop {
            if let Some(value) = self.step()? {
                return Ok(value);
            }
            let mut progress = false;
            while let Some(request) = self.next_read() {
                progress = true;
                let result = read(request.span());
                let failed = result.is_err();
                request.complete(0, result);
                if failed {
                    break;
                }
            }
            if !progress {
                wait()?
            }
        }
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
        loop {
            if let Some(value) = self.step()? {
                return Ok(value);
            }
            let mut landed = false;
            while let Some(request) = self.next_read() {
                let future = read(request.span());
                // Register a pending call only after its first poll. In
                // particular no later request holds credit at that poll.
                let mut call = Box::pin(async move {
                    let result = future.await;
                    let failed = result.is_err();
                    request.complete(0, result);
                    failed
                });
                match futures::poll!(&mut call) {
                    std::task::Poll::Pending => reads.push(call),
                    std::task::Poll::Ready(failed) => {
                        landed = true;
                        if failed { break; }
                    }
                }
            }
            if !landed && reads.next().await.is_none() {
                wait().await;
            }
        }
    }

    fn object(&self, id: u32) -> Option<Arc<Object>> {
        match self.scope.names.source(id) {
            Source::Named(object, _) => Some(object),
            _ => None,
        }
    }

    fn named(&self, object: Option<u32>, place: &str, e: VortexError) -> VortexError {
        let name = object.and_then(|i| self.object(i)).map_or_else(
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
