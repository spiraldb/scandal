//! Local files, and what is read from them.

use std::any::Any;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use scandal::host::LocalFileDriver;
use scandal_next::plan::{AnyCell, Cell, Children, Input, Inputs, Need, Plan, Span, Step};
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
    /// Opens the files and reads their footers. It blocks.
    pub(crate) fn open(paths: &[PathBuf], session: &VortexSession) -> VortexResult<(Self, Arc<Plan>)> {
        let mut files = Self { files: vec![], bytes_total: 0, reads: AtomicU64::new(0), bytes_read: AtomicU64::new(0) };
        let mut plans: Vec<Arc<Plan>> = vec![];
        for (object, path) in paths.iter().enumerate() {
            let format = Format::of(path).ok_or_else(|| vortex_err!("{} is neither .parquet nor .vortex", path.display()))?;
            let file = File::open(path)?;
            let len = file.metadata()?.len();
            files.files.push((file, format));
            files.bytes_total += len;
            let root = format.open(u32::try_from(object)?, len, session);
            let plan = files.resolve(root.erase().as_ref())?;
            let plan = plan.downcast::<Arc<Plan>>().map_err(|_| vortex_err!("internal: the root of a file is not a plan"))?;
            plans.push(Arc::clone(&plan));
        }
        let Some(dtype) = plans.first().map(|plan| plan.dtype.clone()) else { vortex_bail!("a table needs a file") };
        for (plan, path) in plans.iter().zip(paths) {
            vortex_ensure!(plan.dtype == dtype, "{} has type {}, and the first file has {dtype}", path.display(), plan.dtype);
        }
        if plans.len() == 1 {
            return Ok((files, plans.remove(0)));
        }
        plans.retain(|plan| plan.rows > 0);
        let row_ends = plans.iter().scan(0, |end, plan| { *end += plan.rows; Some(*end) }).collect();
        Ok((files, Arc::new(Plan::concat(dtype, row_ends, Children::resident(plans)))))
    }

    pub(crate) fn read(&self, span: Span) -> VortexResult<ByteBuffer> {
        let (file, format) = &self.files[span.object as usize];
        self.reads.fetch_add(1, Relaxed);
        self.bytes_read.fetch_add(u64::from(span.len), Relaxed);
        Ok(LocalFileDriver::read_at(file, span.offset, span.len as usize, format.alignment())?)
    }

    /// The core resolves cells only inside a scan, and a table needs its schema before one.
    fn resolve(&self, cell: &dyn AnyCell) -> VortexResult<Arc<dyn Any + Send + Sync>> {
        if let Some(value) = cell.resident() {
            return Ok(value);
        }
        let load = |need: &Need| Ok::<_, vortex_error::VortexError>(match need {
            Need::Bytes(span) => Input::Bytes(self.read(*span)?),
            Need::Value(cell) => Input::Value(self.resolve(cell.as_ref())?),
        });
        let mut inputs = cell.inputs().iter().map(load).collect::<VortexResult<Vec<_>>>()?;
        loop {
            match cell.parse(&Inputs(&inputs))? {
                Step::Ready(value, _) => return Ok(value),
                Step::More(needs) => for need in &needs { inputs.push(load(need)?) },
            }
        }
    }

    /// Reads and bytes of all scans so far, footers included.
    pub fn io(&self) -> (u64, u64) { (self.reads.load(Relaxed), self.bytes_read.load(Relaxed)) }
}
