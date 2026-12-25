//! Local files, and what is read from them.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use scandal::host::LocalFileDriver;
use scandal_next::plan::{Cell, Children, Inputs, Need, Plan, Span, Step};
use vortex_buffer::{Alignment, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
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
    files: Vec<(File, Format)>,
    pub bytes_total: u64,
    reads: AtomicU64,
    bytes_read: AtomicU64,
}

impl Files {
    /// Opens the files, which blocks, and describes the table that their footers make.
    pub(crate) fn open(paths: Vec<PathBuf>, session: &VortexSession) -> VortexResult<(Self, Cell<Arc<Plan>>)> {
        let mut files = Self { files: vec![], bytes_total: 0, reads: AtomicU64::new(0), bytes_read: AtomicU64::new(0) };
        let mut roots = vec![];
        for (object, path) in paths.iter().enumerate() {
            let format = Format::of(path).ok_or_else(|| vortex_err!("{} is neither .parquet nor .vortex", path.display()))?;
            let file = File::open(path)?;
            let len = file.metadata()?.len();
            files.files.push((file, format));
            files.bytes_total += len;
            roots.push(Need::Value(format.open(u32::try_from(object)?, len, session).erase()));
        }
        Ok((files, Cell::new(roots, move |roots| Ok(Step::Ready(Arc::new(join(&paths, roots)?), 0)))))
    }

    pub(crate) fn read(&self, span: Span) -> VortexResult<ByteBuffer> {
        let (file, format) = &self.files[span.object as usize];
        self.reads.fetch_add(1, Relaxed);
        self.bytes_read.fetch_add(u64::from(span.len), Relaxed);
        Ok(LocalFileDriver::read_at(file, span.offset, span.len as usize, format.alignment())?)
    }

    /// Reads and bytes of all scans so far, footers included.
    pub fn io(&self) -> (u64, u64) { (self.reads.load(Relaxed), self.bytes_read.load(Relaxed)) }
}

fn join(paths: &[PathBuf], roots: &Inputs) -> VortexResult<Plan> {
    let plans: Vec<_> = (0..roots.len()).map(|i| Arc::clone(&*roots.value::<Arc<Plan>>(i))).collect();
    let Some(dtype) = plans.first().map(|plan| plan.dtype.clone()) else { vortex_bail!("a table needs a file") };
    for (plan, path) in plans.iter().zip(paths) {
        vortex_ensure!(plan.dtype == dtype, "{} has type {}, and the first file has {dtype}", path.display(), plan.dtype);
    }
    let plans: Vec<_> = plans.into_iter().filter(|plan| plan.rows > 0).collect();
    let row_ends = plans.iter().scan(0, |end, plan| { *end += plan.rows; Some(*end) }).collect();
    Ok(Plan::concat(dtype, row_ends, Children::resident(plans)))
}
