//! Local files, and what is read from them.

use std::fs::File;
#[cfg(target_os = "linux")]
use std::cell::RefCell;
#[cfg(target_os = "linux")]
use std::io::IoSliceMut;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

#[cfg(target_os = "linux")]
use rustix::io::{ReadWriteFlags, preadv2};
use scandal::host::LocalFileDriver;
use scandal_next::plan::{Cell, Plan, Span, Step};
use scandal_next::seam::Object;
use scandal_next::seam::core::Source;
use vortex_buffer::{Alignment, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_session::VortexSession;

use crate::{device::desk, trace};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Format { Parquet, Vortex }

impl Format {
    pub fn of(path: &Path) -> Option<Self> {
        match path.extension()?.to_str()? {
            "parquet" => Some(Self::Parquet),
            "vortex" => Some(Self::Vortex),
            _ => None,
        }
    }

    fn open(self, object: u32, len: u64, session: &VortexSession) -> Cell<Arc<Plan>> {
        match self {
            Self::Parquet => scandal_next_parquet::open(object, len, session),
            Self::Vortex => scandal_next_vortex::open(object, len, session),
        }
    }

    /// Vortex copies buffers that are not aligned, and a read of the engine does not say what it needs.
    fn alignment(self) -> Alignment {
        match self {
            Self::Parquet => Alignment::none(),
            Self::Vortex => Alignment::new(64),
        }
    }
}

/// One open file, and what was read from it. Tables that name the same file share it.
pub(crate) struct Opened {
    file: File,
    format: Format,
    reads: AtomicU64,
    bytes_read: AtomicU64,
}

impl Opened {
    pub(crate) const POLL_BYTES: usize = 64 * 1024;

    /// A link estimate cannot guarantee residency. One kernel cache-only
    /// attempt, with no blocking fallback in a poll, even on a short read.
    #[cfg(target_os = "linux")]
    pub(crate) fn cached(&self, offset: u64, len: usize) -> Option<ByteBuffer> {
        if !trace::is_near() { return None }
        // One reusable page-cache copy per polling thread. Larger packets
        // stay on readers. Allocate the aligned result only on a full hit.
        thread_local! {
            static SCRATCH: RefCell<Box<[u8]>> = RefCell::new(vec![0; Opened::POLL_BYTES].into_boxed_slice());
        }
        SCRATCH.with_borrow_mut(|scratch| {
            let data = scratch.get_mut(..len)?;
            let n = trace::read(len, || preadv2(&self.file, &mut [IoSliceMut::new(data)], offset, ReadWriteFlags::NOWAIT)).ok()?;
            if n != len { return None }
            self.reads.fetch_add(1, Relaxed);
            self.bytes_read.fetch_add(len as u64, Relaxed);
            Some(ByteBuffer::copy_from_aligned(data, self.format.alignment()))
        })
    }

    #[cfg(not(target_os = "linux"))]
    pub(crate) fn cached(&self, _: u64, _: usize) -> Option<ByteBuffer> { None }

    pub(crate) fn read(&self, offset: u64, len: usize) -> VortexResult<ByteBuffer> {
        self.reads.fetch_add(1, Relaxed);
        self.bytes_read.fetch_add(len as u64, Relaxed);
        Ok(trace::read(len, || LocalFileDriver::read_at(&self.file, offset, len, self.format.alignment()))?)
    }
}

/// What tells one state of a file from another: the device and inode where there are such, and
/// the length and the time of the last change.
fn revision(metadata: &std::fs::Metadata) -> VortexResult<Vec<u8>> {
    let changed = match metadata.modified()?.duration_since(std::time::UNIX_EPOCH) {
        Ok(d) => d.as_nanos() as i128,
        Err(e) => -(e.duration().as_nanos() as i128),
    };
    let mut revision = [metadata.len().to_le_bytes().as_slice(), changed.to_le_bytes().as_slice()].concat();
    #[cfg(unix)]
    {
        revision.extend([metadata.ctime().to_le_bytes(), metadata.ctime_nsec().to_le_bytes()].concat());
        revision.extend([metadata.dev().to_le_bytes(), metadata.ino().to_le_bytes()].concat());
    }
    Ok(revision)
}

/// The objects of a scan. An object id is a position in `files`.
pub struct Files {
    files: Vec<Arc<Opened>>,
    /// Each file as the device of the process knows it: its path, and the state of the file
    /// that was opened.
    pub(crate) objects: Vec<Object>,
    pub bytes_total: u64,
}

impl Files {
    pub(crate) fn len(&self) -> usize { self.files.len() }

    /// Opens the files, which blocks, and describes the table that their footers make.
    pub(crate) fn open(paths: Vec<PathBuf>, session: &VortexSession) -> VortexResult<(Self, Cell<Arc<Plan>>)> {
        let mut files = Self { files: vec![], objects: vec![], bytes_total: 0 };
        let mut roots = vec![];
        for (object, path) in paths.iter().enumerate() {
            let format = Format::of(path).ok_or_else(|| vortex_err!("{} is neither .parquet nor .vortex", path.display()))?;
            let file = File::open(path)?;
            let metadata = file.metadata()?;
            let len = metadata.len();
            let named = Object { name: path.as_os_str().as_encoded_bytes().to_vec(), revision: revision(&metadata)? };
            let opened = Opened { file, format, reads: AtomicU64::new(0), bytes_read: AtomicU64::new(0) };
            files.files.push(desk().open(Source::new(&named.name, &named.revision), opened));
            files.objects.push(named);
            files.bytes_total += len;
            roots.push(format.open(u32::try_from(object)?, len, session));
        }
        let root = if roots.len() == 1 {
            roots.remove(0)
        } else {
            Cell::read(roots, move |roots| Ok(Step::Ready(Arc::new(join(roots)?), 0)))
        };
        Ok((files, root))
    }

    #[doc(hidden)]
    pub fn read(&self, span: Span) -> VortexResult<ByteBuffer> {
        self.files[span.object as usize].read(span.offset, span.len as usize)
    }

    pub(crate) fn validate(&self) -> VortexResult<()> {
        for (opened, object) in self.files.iter().zip(&self.objects) {
            if revision(&opened.file.metadata()?)? != object.revision {
                vortex_bail!("file changed during scan: {}", String::from_utf8_lossy(&object.name));
            }
        }
        Ok(())
    }

    /// Reads and bytes of its files so far, by any table that has them open, footers included.
    pub fn io(&self) -> (u64, u64) {
        self.files.iter().fold((0, 0), |(reads, bytes), file| (reads + file.reads.load(Relaxed), bytes + file.bytes_read.load(Relaxed)))
    }
}

fn join(roots: impl Iterator<Item = Arc<Arc<Plan>>>) -> VortexResult<Plan> {
    let plans: Vec<_> = roots.map(|plan| Arc::clone(&*plan)).collect();
    let Some(dtype) = plans.first().map(|plan| plan.dtype().clone()) else { vortex_bail!("a table needs a file") };
    Plan::concat(dtype, plans)
}
