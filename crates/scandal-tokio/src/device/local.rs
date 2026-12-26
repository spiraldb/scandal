use std::collections::HashMap;
use std::fs::File;
use std::io::{self, ErrorKind};
use std::os::unix::fs::FileExt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Sender};
use std::thread;

use parking_lot::Mutex;

use super::*;

pub type Local<K> = LocalQueue<Read<K>>;

/// The file queue returns each host token unchanged with its landing.
pub struct LocalQueue<T> {
    queue: Sender<Vec<T>>,
    help: Box<dyn Fn() -> bool + Send + Sync>,
    stopped: Arc<AtomicBool>,
}

impl<K: Kinds> LocalQueue<Read<K>> {
    /// Transfer one open, immutable file per source. Workers share the
    /// descriptors, including across submissions from different threads.
    pub fn new(
        readers: usize,
        files: impl IntoIterator<Item = (Source, File)>,
        epoch: Instant,
        land: impl Fn(Packet<Read<K>>) + Send + Sync + 'static,
    ) -> io::Result<Self> {
        Self::with_span(readers, files, epoch, |read| read.span().clone(), land)
    }
}

impl<T: Send + 'static> LocalQueue<T> {
    pub fn with_span(
        readers: usize,
        files: impl IntoIterator<Item = (Source, File)>,
        epoch: Instant,
        span: fn(&T) -> Span,
        land: impl Fn(Packet<T>) + Send + Sync + 'static,
    ) -> io::Result<Self> {
        if readers == 0 { return Err(ErrorKind::InvalidInput.into()); }
        let files = Arc::new(files.into_iter().collect::<HashMap<_,_>>());
        let land = Arc::new(land);
        let (queue, rx) = mpsc::channel::<Vec<T>>();
        let rx = Arc::new(Mutex::new(rx));
        let stopped = Arc::new(AtomicBool::new(false));
        let read = {
            let stopped = stopped.clone();
            Arc::new(move |reads: Vec<T>, buffers: &mut [Bin;13]| {
                let mut results = Vec::with_capacity(reads.len());
                for bin in &mut *buffers { bin.cursor = 0; }
                let single = (files.len() == 1).then(|| files.iter().next().unwrap());
                for read in &reads {
                    let span = &span(read);
                    let started_ns = now(epoch);
                    let result = if stopped.load(Ordering::Acquire) {
                        Err(Error::Cancelled)
                    } else if let Some(file) = single
                        .and_then(|(key,file)| (key == &span.source).then_some(file))
                        .or_else(|| files.get(&span.source))
                    {
                        read_at(file, span, buffers, &stopped)
                    } else {
                        Err(Error::Missing)
                    };
                    results.push(Landing { result, started_ns, now_ns: now(epoch) });
                }
                land(Packet { reads, results });
            })
        };
        for _ in 0..readers {
            let (rx,read) = (rx.clone(),read.clone());
            thread::Builder::new().name("scandal-read".into()).spawn(move || {
                let mut buffers = Default::default();
                loop {
                    let Ok(reads) = rx.lock().recv() else { break };
                    read(reads,&mut buffers);
                }
            })?;
        }
        let help = Box::new(move || {
            let Some(reads) = rx.try_lock().and_then(|r|r.try_recv().ok()) else { return false };
            read(reads,&mut Default::default());
            true
        });
        Ok(Self { queue, stopped, help })
    }

    /// Take one queued packet on an otherwise idle blocking worker.
    /// Never wait for a submission or hold the receiver while reading.
    pub fn try_read(&self) -> bool { (self.help)() }

    /// Allow independent landings within a submission. Retain packet
    /// order for clients of submit_reads that require a single callback.
    pub fn submit_shared(&self, reads: Vec<T>, lanes: usize) {
        let size = reads.len().div_ceil(lanes.max(1));
        if reads.len() <= size { return self.submit_reads(reads) }
        let mut reads = reads.into_iter();
        while reads.len() != 0 {
            self.submit_reads(reads.by_ref().take(size).collect());
        }
    }

    /// Accept a packet already pulled by the host.
    pub fn submit_reads(&self, reads: Vec<T>) {
        if !reads.is_empty() {
            self.queue.send(reads).expect("reader pool exited");
        }
    }
}

impl<T> Drop for LocalQueue<T> {
    fn drop(&mut self) { self.stopped.store(true, Ordering::Release); }
}

// Power-of-two classes from 1 KiB to 4 MiB. Never keep a multi-MiB
// backing for a small range. Limit the idle capacity of each reader.
#[derive(Default)]
struct Bin {
    slots: Vec<Arc<Vec<u8>>>,
    cursor: usize,
}

impl Bin {
    fn available(&mut self, limit: usize) -> Option<&mut Arc<Vec<u8>>> {
        while self.cursor < self.slots.len() && Arc::strong_count(&self.slots[self.cursor]) != 1 {
            self.cursor += 1;
        }
        if self.cursor == limit { return None; }
        if self.cursor == self.slots.len() { self.slots.push(Arc::default()); }
        self.cursor += 1;
        Some(&mut self.slots[self.cursor-1])
    }
}

fn read_at(
    file: &File, span: &Span, buffers: &mut [Bin], stopped: &AtomicBool,
) -> Result<Data, Error> {
    let n = usize::try_from(span.len()).map_err(|_| Error::InvalidResponse)?;
    let class = n.max(1024).checked_next_power_of_two().ok_or(Error::InvalidResponse)?;
    let mut fresh;
    let slot = match buffers.get_mut(class.ilog2() as usize - 10) {
        Some(bin) => bin.available(((1 << 20) / class).clamp(1, 512)),
        None => None,
    };
    let slot = match slot {
        Some(slot) => slot,
        None => {
            fresh = Arc::default();
            &mut fresh
        }
    };
    // Only Data owns other references and it never exposes a Weak.
    let data = Arc::get_mut(slot).unwrap();
    let align = Alignment::DEFAULT_ALIGNMENT.as_usize();
    let capacity = n.checked_add(align-1).ok_or(Error::InvalidResponse)?;
    if data.len() < capacity {
        data.try_reserve_exact(capacity-data.len())
            .map_err(|e| Error::File(Arc::new(io::Error::other(e))))?;
        data.resize(capacity, 0);
    }
    let start = data.as_ptr().align_offset(align);
    let data = &mut data[start..start+n];
    let mut done = 0;
    while done < n {
        if stopped.load(Ordering::Acquire) { return Err(Error::Cancelled); }
        match file.read_at(&mut data[done..], span.bytes.start + done as u64) {
            Ok(0) => break,
            Ok(bytes) => done += bytes,
            Err(e) if e.kind() == ErrorKind::Interrupted => {}
            Err(e) => return Err(Error::File(Arc::new(e))),
        }
    }
    Ok(Data(Storage::File(slot.clone(), start..start+done)))
}
