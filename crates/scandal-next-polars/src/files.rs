//! Bind a listing at its endpoints. Middle files are opened on discovery reads.
use std::fs::{File, Metadata};
use std::io::{Read, Seek, SeekFrom};
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::SystemTime;

use scandal_next::files::{FileOps, Files, Reader, local_revision, object_name};
use scandal_next::plan::{Cell, Directory, Names, Plan, Span};
use scandal_next::scan::LinkEstimate;
use scandal_next::seam::Load;
use vortex_array::ExecutionCtx;
use vortex_buffer::{Alignment, ByteBuffer, ByteBufferMut};
use vortex_error::{VortexResult, vortex_err};

use crate::{Host, now};

#[derive(PartialEq, Eq)]
pub(crate) struct Version(u64, SystemTime, [u64; 4]);

#[cfg(unix)]
fn identity(m: &Metadata) -> [u64; 4] {
    [m.dev(), m.ino(), m.ctime() as u64, m.ctime_nsec() as u64]
}

#[cfg(not(unix))]
fn identity(_: &Metadata) -> [u64; 4] {
    [0; 4]
}

pub(crate) struct Local(File);

impl FileOps for Local {
    type Location = PathBuf;
    type Version = Version;
    type Context = Alignment;

    fn open(_: &Alignment, path: &PathBuf) -> VortexResult<(Self, Version)> {
        let file = Self(File::open(path).map_err(|e| vortex_err!("{}: {e}", path.display()))?);
        let version = file.version(path)?;
        Ok((file, version))
    }

    fn version(&self, _: &PathBuf) -> VortexResult<Version> {
        let m = self.0.metadata()?;
        Ok(Version(m.len(), m.modified()?, identity(&m)))
    }

    fn read(
        &mut self,
        alignment: &Alignment,
        span: Span,
        _: bool,
    ) -> VortexResult<Option<ByteBuffer>> {
        let mut bytes = ByteBufferMut::zeroed_aligned(span.len as usize, *alignment);
        self.0.seek(SeekFrom::Start(span.offset))?;
        self.0.read_exact(bytes.as_mut_slice())?;
        Ok(Some(bytes.freeze()))
    }
}

pub(crate) struct Input {
    pub(crate) files: Files<PathBuf, Version>,
    alignment: Alignment,
}

impl Input {
    pub fn new(paths: Vec<PathBuf>, alignment: Alignment) -> Arc<Self> {
        Self::with_args(paths, alignment, &[])
    }

    pub fn with_args(paths: Vec<PathBuf>, alignment: Alignment, args: &[String]) -> Arc<Self> {
        Arc::new(Self {
            files: Files::new(paths, |p| {
                object_name(p.as_os_str().as_encoded_bytes(), args)
            }),
            alignment,
        })
    }

    pub fn pins(&self) -> &scandal_next::files::Pins {
        &self.files.pinned
    }

    pub(crate) fn read(&self, reader: &mut Reader<Local>, span: Span) -> VortexResult<ByteBuffer> {
        reader
            .read(&self.files, &self.alignment, span, true)?
            .ok_or_else(|| vortex_err!("incomplete read"))
    }

    fn tail(&self, i: usize) -> Option<Span> {
        let Version(len, modified, id) = self.files.version(i)?;
        self.files
            .publish(i, local_revision(*len, *modified, *id, SystemTime::now()));
        Some(Span::trailer(i.try_into().ok()?, *len))
    }

    pub fn load<T: Send + Sync + 'static>(
        &self,
        host: &Host,
        root: Cell<T>,
    ) -> VortexResult<Arc<T>> {
        let mut reader = Reader::default();
        Load::new(&root, &host.session, &[])
            .with_store(
                Some(host.store.clone()),
                LinkEstimate::LOCAL_DISK,
                now,
                self.pins().clone(),
            )
            .run(
                |s| self.read(&mut reader, s),
                || unreachable!("private load bank"),
            )
    }

    pub fn listing(
        self: &Arc<Self>,
        host: &Arc<Host>,
        open: impl Fn(Span) -> Cell<Arc<Plan>> + Send + Sync + 'static,
    ) -> VortexResult<Arc<Plan>> {
        let open = Arc::new(open);
        let len = self.files.locations.len();
        let tasks: Vec<_> = Directory::sample(len)
            .map(|i| {
                let input = self.clone();
                let open = open.clone();
                let h = host.clone();
                host.pool.spawn(async move {
                    input.read(
                        &mut Reader::default(),
                        Span {
                            object: i.try_into()?,
                            offset: 0,
                            len: 0,
                        },
                    )?;
                    let span = input.tail(i).ok_or_else(|| vortex_err!("missing footer"))?;
                    input.load(&h, open(span)).map(Arc::unwrap_or_clone)
                })
            })
            .collect();
        let mut sample = Vec::new();
        for task in tasks {
            sample.push(host.pool.block_on(task).map_err(|e| vortex_err!("{e}"))??);
        }
        let input = self.clone();
        Directory::with_columns(
            sample,
            len,
            move |i| Some(open(input.tail(i)?)),
            vec![],
            &mut ExecutionCtx::new(host.session.clone()),
            Names::Exact,
        )
    }
}
