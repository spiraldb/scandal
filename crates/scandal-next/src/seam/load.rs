//! One bind-time value, read before there is a scan: the footer of a file or the listing of a table.
//! A host steps it, asks for each read when it can start one, and hands over what lands. Nothing
//! here waits or runs on its own.

use std::marker::PhantomData;
use std::ops::Range;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use rustc_hash::FxHashSet;
use vortex_array::ExecutionCtx;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexError, VortexResult, vortex_bail, vortex_err};
use vortex_session::VortexSession;

use super::Object;
use crate::lattice::cursor::Arrived;
use crate::plan::{AnyCell, Cell, Need, Span, Value};

#[cfg(test)]
mod tests;

/// Load an individual cell with a synchronous reader of numbered spans, one read at a time.
pub fn load<T: Send + Sync + 'static>(
    root: &Cell<T>, session: &VortexSession, read: impl FnMut(Span) -> VortexResult<ByteBuffer>,
) -> VortexResult<Arc<T>> {
    Load::new(root, session, &[]).run(read)
}

/// A value on its way, with every cell that it needs.
pub struct Load<T> {
    cells: Vec<Arc<dyn AnyCell>>, objects: Vec<Object>, ctx: ExecutionCtx, landed: Landed, made: Vec<(Arc<dyn AnyCell>, Value)>,
    /// What the last step lacked, and what the host reads now.
    wanted: Vec<Span>, flying: Vec<Span>, value: PhantomData<fn() -> T>,
}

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

impl<T: Send + Sync + 'static> Load<T> {
    /// `objects` are those that the spans count. Without any, spans are not checked and errors name none.
    pub fn new(root: &Cell<T>, session: &VortexSession, objects: &[Object]) -> Self {
        // Children first, so that a failure is the failure of the cell that made it.
        fn visit(cell: Arc<dyn AnyCell>, seen: &mut FxHashSet<usize>, cells: &mut Vec<Arc<dyn AnyCell>>) {
            if !seen.insert(Arc::as_ptr(&cell).cast::<()>() as usize) { return }
            for need in cell.inputs() {
                if let Need::Value(child) = need { visit(child.clone(), seen, cells) }
            }
            cells.push(cell);
        }
        let mut cells = vec![];
        visit(root.erase(), &mut FxHashSet::default(), &mut cells);
        Self {
            cells, objects: objects.to_vec(), ctx: ExecutionCtx::new(session.clone()), landed: Landed::default(), made: vec![],
            wanted: vec![], flying: vec![], value: PhantomData,
        }
    }

    /// Parses what has landed. Without a value there is a read to ask for or one to wait for.
    pub fn step(&mut self) -> VortexResult<Option<Arc<T>>> {
        let (landed, mut root, mut missing) = (&self.landed, None, vec![]);
        let read = |span| landed.get(span);
        let scope = Default::default();
        let seen = Arrived::new(&read, &self.ctx, &scope);
        *seen.cells.borrow_mut() = std::mem::take(&mut self.made);
        for cell in &self.cells {
            root = catch_unwind(AssertUnwindSafe(|| seen.value(cell))).unwrap_or_else(|_| Err(vortex_err!("a parser panicked"))).map_err(|e| {
                let object = cell.inputs().iter().find_map(|need| match need { Need::Bytes(span) => Some(span.object), Need::Value(_) => None });
                self.named(object, "", e)
            })?;
            missing.extend(seen.missing.take());
        }
        self.made = seen.cells.take();
        if let Some(value) = root { return value.downcast().map(Some).map_err(|_| vortex_err!("wrong bind result type")) }
        if !self.objects.is_empty() && let Some(span) = missing.iter().find(|span| span.object as usize >= self.objects.len()) {
            vortex_bail!("unknown object {}", span.object)
        }
        let known: Vec<_> = self.landed.0.iter().map(|(span, _)| *span).chain(self.flying.iter().copied()).collect();
        self.wanted = union(missing, &known);
        self.wanted.reverse();
        Ok(None)
    }

    /// The next read, for a host that can start one now.
    pub fn next_read(&mut self) -> Option<Span> {
        let span = self.wanted.pop()?;
        self.flying.push(span);
        Some(span)
    }

    /// The host has done a read that it was given.
    pub fn land(&mut self, span: Span, result: VortexResult<ByteBuffer>) -> VortexResult<()> {
        self.flying.retain(|s| *s != span);
        let bytes = result.and_then(|bytes| {
            if bytes.len() == span.len as usize { Ok(bytes) } else { Err(vortex_err!("short read of {} bytes", bytes.len())) }
        }).map_err(|e| self.named(Some(span.object), &format!(" {span:?}"), e))?;
        self.landed.0.push((span, bytes));
        Ok(())
    }

    /// To the end on this thread, for a host that reads where it stands.
    pub fn run(mut self, mut read: impl FnMut(Span) -> VortexResult<ByteBuffer>) -> VortexResult<Arc<T>> {
        loop {
            if let Some(value) = self.step()? { return Ok(value) }
            while let Some(span) = self.next_read() { self.land(span, read(span))? }
        }
    }

    fn named(&self, object: Option<u32>, place: &str, e: VortexError) -> VortexError {
        let name = object.and_then(|i| self.objects.get(i as usize)).map_or_else(|| "bind".into(), |o| String::from_utf8_lossy(&o.name).into_owned());
        vortex_err!("{name}{place}: {e}")
    }
}
