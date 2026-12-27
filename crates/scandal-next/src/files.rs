//! A bind and its executions share pins. Only readers own open files.
use once_cell::race::OnceBox;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use crossbeam_queue::SegQueue;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail};

use crate::plan::{Object, Span};
use crate::scan::Read;

pub type Pins = Arc<[std::sync::OnceLock<Arc<Object>>]>;

pub struct Files<L, V> {
    pub pinned: Pins,
    pub objects: Vec<Object>,
    pub locations: Vec<L>,
    bind: Arc<()>,
    versions: Vec<OnceBox<V>>,
    reads: AtomicU64,
    bytes: AtomicU64,
}

impl<L, V: Eq> Files<L, V> {
    pub fn new(locations: Vec<L>, name: impl Fn(&L) -> Vec<u8>) -> Self {
        Self {
            pinned: locations.iter().map(|_| Default::default()).collect(),
            objects: locations.iter().map(|l| Object {
                name: name(l), revision: vec![],
            }).collect(),
            bind: Arc::new(()),
            versions: locations.iter().map(|_| OnceBox::new()).collect(),
            locations,
            reads: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
        }
    }

    /// Publish only after opening the handle. Until then the zero-length
    /// discovery request uses the bind-local name.
    pub fn publish(&self, i: usize, revision: Vec<u8>) {
        self.pinned[i].get_or_init(|| Arc::new(Object {
            name: self.objects[i].name.clone(), revision,
        }));
    }

    pub fn span(&self, read: &Read) -> VortexResult<Span> {
        let span = read.span();
        if let Some(object) = read.object()
            && self.pinned.get(span.object as usize).and_then(|p| p.get()).map(AsRef::as_ref) != Some(object)
        {
            vortex_bail!("unopened revision of {:?}", object.name);
        }
        Ok(span)
    }

    pub fn version(&self, index: usize) -> Option<&V> {
        self.versions.get(index)?.get()
    }

    // Never run host code inside the publication. Concurrent openers
    // compare their own observation with the one that won.
    pub fn pin(&self, index: usize, observed: V) -> VortexResult<&V> {
        let slot = &self.versions[index];
        let observed = if slot.get().is_some() {
            observed
        } else {
            match slot.set(Box::new(observed)) {
                Ok(()) => return Ok(slot.get().unwrap()),
                Err(other) => *other,
            }
        };
        let version = slot.get().unwrap();
        if *version != observed {
            vortex_bail!("file changed since bind: {}", String::from_utf8_lossy(&self.objects[index].name))
        }
        Ok(version)
    }

    /// A store's metadata is its handle. Conditional range requests
    /// return their own observation, with no second HEAD.
    pub async fn read_async(
        &self, span: Span,
        open: impl AsyncFnOnce() -> VortexResult<V>,
        read: impl AsyncFnOnce(&V) -> VortexResult<(ByteBuffer, V)>,
    ) -> VortexResult<ByteBuffer> {
        let i = span.object as usize;
        let handle = match self.version(i) {
            Some(pin) => pin,
            None => self.pin(i, open().await?)?,
        };
        if span.len == 0 { return Ok(ByteBuffer::empty()); }
        self.issue(span);
        let (bytes, observed) = read(handle).await?;
        self.pin(i, observed)?;
        Ok(bytes)
    }

    fn issue(&self, span: Span) {
        self.reads.fetch_add(1, Relaxed);
        self.bytes.fetch_add(span.len.into(), Relaxed);
    }

    pub fn io(&self) -> (u64, u64) {
        (self.reads.load(Relaxed), self.bytes.load(Relaxed))
    }
}

pub struct Reader<H>(Option<(Arc<()>, u32, H)>);

impl<H> Default for Reader<H> {
    fn default() -> Self { Self(None) }
}

impl<H> Reader<H> {
    pub fn handle(&self) -> Option<&H> {
        self.0.as_ref().map(|(_, _, h)| h)
    }

    pub fn handle_mut(&mut self) -> Option<&mut H> {
        self.0.as_mut().map(|(_, _, h)| h)
    }

    pub fn lend(&self, share: impl FnOnce(&H) -> Option<H>) -> Option<Self> {
        let (bind, id, handle) = self.0.as_ref()?;
        Some(Self(Some((bind.clone(), *id, share(handle)?))))
    }

    /// May decline only before a blocking operation. A prefix belongs to
    /// the handle until this same span is resumed on a blocking thread.
    pub fn read<L, V: Eq>(
        &mut self, files: &Files<L, V>, span: Span, wait: bool,
        open: impl FnOnce(&L) -> VortexResult<(H, V)>,
        read: impl FnOnce(&mut H) -> VortexResult<Option<ByteBuffer>>,
        version: impl FnOnce(&H, &V) -> VortexResult<V>,
    ) -> VortexResult<Option<ByteBuffer>> {
        let i = span.object as usize;
        if self.0.as_ref().is_none_or(|(bind, id, _)| {
            *id != span.object || !Arc::ptr_eq(bind, &files.bind)
        }) {
            self.0 = None;
            if !wait { return Ok(None); }
            let Some(location) = files.locations.get(i) else { vortex_bail!("unknown file {i}") };
            let (handle, observed) = open(location)?;
            files.pin(i, observed)?;
            self.0 = Some((files.bind.clone(), span.object, handle));
            if span.len == 0 { return Ok(Some(ByteBuffer::empty())); }
        }
        let (_, _, handle) = self.0.as_mut().unwrap();
        let result = if span.len == 0 {
            if !wait { return Ok(None); }
            Ok(Some(ByteBuffer::empty()))
        } else {
            let result = read(handle);
            if matches!(result, Ok(None)) { return result; }
            files.issue(span);
            result
        };
        files.pin(i, version(handle, files.version(i).unwrap())?)?;
        result
    }
}

/// Exclusive handles circulate only within one execution.
pub struct Handoff<H>(Vec<SegQueue<Reader<H>>>);

impl<H> Handoff<H> {
    pub fn new(count: usize) -> Self {
        Self((0..count).map(|_| SegQueue::new()).collect())
    }

    pub fn serve<T>(&self, request: &Read, span: Span, run: impl FnOnce(&mut Reader<H>) -> VortexResult<T>) -> VortexResult<T> {
        let queue = &self.0[span.object as usize];
        let mut reader = queue.pop().unwrap_or_default();
        let result = run(&mut reader)?;
        if span.len == 0 || request.more_for_object() {
            queue.push(reader);
        }
        Ok(result)
    }
}
