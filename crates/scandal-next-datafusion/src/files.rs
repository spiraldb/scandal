//! Local files, and what is read from them.

use std::fs::File;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use scandal::host::LocalFileDriver;
use scandal_next::plan::{Cell, Plan, Span, Step};
use vortex_buffer::{Alignment, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_session::VortexSession;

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

/// The objects of a scan. An object id is a position in `files`.
pub struct Files {
    files: Vec<(File, Format, PathBuf, std::fs::Metadata)>,
    pub bytes_total: u64,
    reads: AtomicU64,
    bytes_read: AtomicU64,
}

impl Files {
    pub(crate) fn len(&self) -> usize { self.files.len() }

    /// Opens the files, which blocks, and describes the table that their footers make.
    pub(crate) fn open(paths: Vec<PathBuf>, session: &VortexSession) -> VortexResult<(Self, Cell<Arc<Plan>>)> {
        let mut files = Self { files: vec![], bytes_total: 0, reads: AtomicU64::new(0), bytes_read: AtomicU64::new(0) };
        let mut roots = vec![];
        for (object, path) in paths.iter().enumerate() {
            let format = Format::of(path).ok_or_else(|| vortex_err!("{} is neither .parquet nor .vortex", path.display()))?;
            let file = File::open(path)?;
            let revision = file.metadata()?;
            let len = revision.len();
            files.files.push((file, format, path.clone(), revision));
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

    pub(crate) fn read(&self, span: Span) -> VortexResult<ByteBuffer> {
        let (file, format, ..) = &self.files[span.object as usize];
        self.reads.fetch_add(1, Relaxed);
        self.bytes_read.fetch_add(u64::from(span.len), Relaxed);
        Ok(LocalFileDriver::read_at(file, span.offset, span.len as usize, format.alignment())?)
    }

    pub(crate) fn validate(&self) -> VortexResult<()> {
        for (file, _, path, revision) in &self.files {
            let now = file.metadata()?;
            let changed = now.len() != revision.len() || now.modified()? != revision.modified()?;
            #[cfg(unix)]
            let changed = changed || (now.ctime(), now.ctime_nsec()) != (revision.ctime(), revision.ctime_nsec());
            if changed {
                vortex_bail!("file changed during scan: {}", path.display());
            }
        }
        Ok(())
    }

    /// Reads and bytes of all scans so far, footers included.
    pub fn io(&self) -> (u64, u64) { (self.reads.load(Relaxed), self.bytes_read.load(Relaxed)) }
}

fn join(roots: impl Iterator<Item = Arc<Arc<Plan>>>) -> VortexResult<Plan> {
    let plans: Vec<_> = roots.map(|plan| Arc::clone(&*plan)).collect();
    let Some(dtype) = plans.first().map(|plan| plan.dtype().clone()) else { vortex_bail!("a table needs a file") };
    Plan::concat(dtype, plans)
}
