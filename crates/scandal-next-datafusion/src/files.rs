//! The files of a table, and how DataFusion's side reads them.

use std::fs::File;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
#[cfg(target_os = "linux")]
use {
    rustix::io::{ReadWriteFlags, preadv2},
    std::io::IoSliceMut,
    std::os::unix::fs::FileExt,
    vortex_buffer::ByteBufferMut,
};

use datafusion::catalog::Session;
use datafusion::datasource::listing::ListingTableUrl;
use futures::stream::{FuturesUnordered, StreamExt};
use object_store::{GetOptions, GetRange, ObjectMeta, ObjectStore, ObjectStoreExt};
use scandal::host::LocalFileDriver;
use scandal_next::plan::{Cell, Plan, Span};
use scandal_next::scan::Memory;
use scandal_next::seam::{Load, Object};
use tokio::sync::Notify;
use vortex_buffer::{Alignment, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_session::VortexSession;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Format {
    Parquet,
    Vortex,
}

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
            Self::Vortex => scandal_next_vortex::ALIGNMENT,
        }
    }
}

/// Where the bytes of a file are.
enum Place {
    /// Read with calls that block, on the threads that Tokio keeps for them.
    Local(File),
    /// Read with futures of the store that the session has for the URL.
    Store {
        store: Arc<dyn ObjectStore>,
        meta: ObjectMeta,
    },
}

pub(crate) struct Opened {
    place: Place,
    format: Format,
    reads: AtomicU64,
    bytes_read: AtomicU64,
}

impl Opened {
    fn new(place: Place, format: Format) -> Self {
        Self {
            place,
            format,
            reads: AtomicU64::new(0),
            bytes_read: AtomicU64::new(0),
        }
    }
}

/// What tells one state of a file from another: the device and inode where there are such, and
/// the length and the time of the last change.
fn revision(metadata: &std::fs::Metadata) -> VortexResult<Vec<u8>> {
    let changed = match metadata.modified()?.duration_since(std::time::UNIX_EPOCH) {
        Ok(d) => d.as_nanos() as i128,
        Err(e) => -(e.duration().as_nanos() as i128),
    };
    let mut revision = [
        metadata.len().to_le_bytes().as_slice(),
        changed.to_le_bytes().as_slice(),
    ]
    .concat();
    #[cfg(unix)]
    {
        revision.extend(
            [
                metadata.ctime().to_le_bytes(),
                metadata.ctime_nsec().to_le_bytes(),
            ]
            .concat(),
        );
        revision.extend([metadata.dev().to_le_bytes(), metadata.ino().to_le_bytes()].concat());
    }
    Ok(revision)
}

/// A file that a table names, before it is known to exist.
#[expect(
    clippy::large_enum_variant,
    reason = "Keep the selected implementation inline for the lifetime of the scan."
)]
pub(crate) enum Location {
    Path(PathBuf),
    Object(Arc<dyn ObjectStore>, ListingTableUrl),
}

impl Location {
    /// As DataFusion resolves the locations of its own tables.
    pub fn parse(state: &dyn Session, location: &str) -> datafusion::common::Result<Self> {
        let url = ListingTableUrl::parse(location)?;
        if url.scheme() == "file"
            && let Ok(path) = url.get_url().to_file_path()
        {
            return Ok(Self::Path(path));
        }
        Ok(Self::Object(
            state.runtime_env().object_store(url.object_store())?,
            url,
        ))
    }

    async fn open(self) -> VortexResult<(Opened, Object, u64)> {
        let format = |path: &Path| {
            Format::of(path)
                .ok_or_else(|| vortex_err!("{} is neither .parquet nor .vortex", path.display()))
        };
        match self {
            Self::Path(path) => tokio::task::spawn_blocking(move || {
                let format = format(&path)?;
                let file = File::open(&path)?;
                let metadata = file.metadata()?;
                let object = Object {
                    name: path.as_os_str().as_encoded_bytes().to_vec(),
                    revision: revision(&metadata)?,
                };
                Ok((
                    Opened::new(Place::Local(file), format),
                    object,
                    metadata.len(),
                ))
            })
            .await
            .map_err(|e| vortex_err!("{e}"))?,
            Self::Object(store, url) => {
                let format = format(Path::new(url.prefix().as_ref()))?;
                let meta = store
                    .head(url.prefix())
                    .await
                    .map_err(|e| vortex_err!("{url}: {e}"))?;
                let revision = format!(
                    "{:?} {:?} {} {}",
                    meta.e_tag, meta.version, meta.size, meta.last_modified
                )
                .into_bytes();
                let (object, len) = (
                    Object {
                        name: url.to_string().into_bytes(),
                        revision,
                    },
                    meta.size,
                );
                Ok((
                    Opened::new(Place::Store { store, meta }, format),
                    object,
                    len,
                ))
            }
        }
    }
}

/// The objects of a scan. An object id is a position in `files`.
pub struct Files {
    files: Vec<Opened>,
    /// The name of each file, and the state of it that was opened.
    pub(crate) objects: Vec<Object>,
    pub bytes_total: u64,
}

impl Files {
    pub(crate) fn len(&self) -> usize {
        self.files.len()
    }

    /// Finds the files and declares their footers. Local files are opened off the threads of the runtime.
    pub(crate) async fn open(
        places: Vec<Location>,
        session: &VortexSession,
    ) -> VortexResult<(Self, Vec<Cell<Arc<Plan>>>)> {
        let mut files = Self {
            files: vec![],
            objects: vec![],
            bytes_total: 0,
        };
        let mut roots = vec![];
        for (opened, object, len) in
            futures::future::try_join_all(places.into_iter().map(Location::open)).await?
        {
            roots.push(
                opened
                    .format
                    .open(u32::try_from(files.files.len())?, len, session),
            );
            files.files.push(opened);
            files.objects.push(object);
            files.bytes_total += len;
        }
        if roots.is_empty() {
            vortex_bail!("a table needs a file")
        }
        Ok((files, roots))
    }

    /// Whether every byte is read with calls that block.
    pub(crate) fn are_local(&self) -> bool {
        self.files
            .iter()
            .all(|file| matches!(file.place, Place::Local(_)))
    }

    /// One attempt on the polling thread. A short read, including zero on a
    /// cache miss, leaves just the suffix for a blocking thread. Kernels and
    /// filesystems without NOWAIT retry the whole span there.
    #[cfg(target_os = "linux")]
    pub(crate) fn cached(&self, span: Span) -> (ByteBufferMut, usize) {
        let file = &self.files[span.object as usize];
        let Place::Local(local) = &file.place else {
            unreachable!("local scan")
        };
        let len = span.len as usize;
        let mut bytes = ByteBufferMut::zeroed_aligned(len, file.format.alignment());
        file.reads.fetch_add(1, Relaxed);
        file.bytes_read.fetch_add(len as u64, Relaxed);
        let read = preadv2(
            local,
            &mut [IoSliceMut::new(bytes.as_mut_slice())],
            span.offset,
            ReadWriteFlags::NOWAIT,
        );
        (bytes, read.unwrap_or(0))
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn finish(
        &self,
        span: Span,
        mut bytes: ByteBufferMut,
        done: usize,
    ) -> VortexResult<ByteBuffer> {
        let Place::Local(local) = &self.files[span.object as usize].place else {
            unreachable!("local scan")
        };
        local.read_exact_at(&mut bytes.as_mut_slice()[done..], span.offset + done as u64)?;
        Ok(bytes.freeze())
    }

    /// For the threads that may block.
    #[doc(hidden)]
    pub fn read_blocking(&self, span: Span) -> VortexResult<ByteBuffer> {
        let (file, len) = (&self.files[span.object as usize], span.len as usize);
        let Place::Local(local) = &file.place else {
            vortex_bail!("a file of an object store")
        };
        file.reads.fetch_add(1, Relaxed);
        file.bytes_read.fetch_add(len as u64, Relaxed);
        Ok(LocalFileDriver::read_at(
            local,
            span.offset,
            len,
            file.format.alignment(),
        )?)
    }

    /// For the threads of the runtime.
    pub(crate) async fn read(self: &Arc<Self>, span: Span) -> VortexResult<ByteBuffer> {
        let (file, len) = (&self.files[span.object as usize], span.len as usize);
        let Place::Store { store, meta } = &file.place else {
            let files = Arc::clone(self);
            return tokio::task::spawn_blocking(move || files.read_blocking(span))
                .await
                .map_err(|e| vortex_err!("{e}"))?;
        };
        file.reads.fetch_add(1, Relaxed);
        file.bytes_read.fetch_add(len as u64, Relaxed);
        let range = span.offset..span.offset + len as u64;
        let options = GetOptions {
            range: Some(GetRange::Bounded(range.clone())),
            if_match: meta.e_tag.clone(),
            version: meta.version.clone(),
            ..Default::default()
        };
        let result = store
            .get_opts(&meta.location, options)
            .await
            .map_err(|e| vortex_err!("{}: {e}", meta.location))?;
        // Some stores ignore the conditions.
        if (&result.meta.e_tag, &result.meta.version, result.meta.size)
            != (&meta.e_tag, &meta.version, meta.size)
        {
            vortex_bail!("file changed during scan: {}", meta.location)
        }
        if result.range != range {
            vortex_bail!("{}: {:?} came for {range:?}", meta.location, result.range)
        }
        let bytes = result
            .bytes()
            .await
            .map_err(|e| vortex_err!("{}: {e}", meta.location))?;
        Ok(ByteBuffer::from(bytes).aligned(file.format.alignment()))
    }

    /// A value that the table needs before there is a scan. Its reads run together, as far as it knows them.
    pub(crate) async fn load<T: Send + Sync + 'static>(
        self: &Arc<Self>,
        root: &Cell<T>,
        session: &VortexSession,
        bank: Arc<Memory>,
    ) -> VortexResult<Arc<T>> {
        let progress = Arc::new(Notify::new());
        let wake = progress.clone();
        let mut load = Load::with_bank(root, session, &self.objects, bank, move || {
            wake.notify_one()
        });
        let mut reads = FuturesUnordered::new();
        loop {
            if let Some(value) = load.step()? {
                return Ok(value);
            }
            reads.extend(
                std::iter::from_fn(|| load.next_read()).map(|read| async move {
                    let result = self.read(read.span()).await;
                    read.complete(0, result);
                }),
            );
            if reads.next().await.is_none() {
                progress.notified().await;
            }
        }
    }

    /// Local files may change while they are open. A store says so itself with each read.
    pub(crate) fn validate(&self) -> VortexResult<()> {
        for (opened, object) in self.files.iter().zip(&self.objects) {
            if let Place::Local(file) = &opened.place
                && revision(&file.metadata()?)? != object.revision
            {
                vortex_bail!(
                    "file changed during scan: {}",
                    String::from_utf8_lossy(&object.name)
                );
            }
        }
        Ok(())
    }

    /// Reads and bytes of its files so far, footers included.
    pub fn io(&self) -> (u64, u64) {
        self.files.iter().fold((0, 0), |(reads, bytes), file| {
            (
                reads + file.reads.load(Relaxed),
                bytes + file.bytes_read.load(Relaxed),
            )
        })
    }
}

#[cfg(all(test, target_os = "linux"))]
#[test]
fn a_partial_cache_hit_keeps_its_prefix_and_counts_one_read() {
    let file = tempfile::tempfile().unwrap();
    file.write_all_at(b"012345", 0).unwrap();
    let files = Files {
        files: vec![Opened::new(Place::Local(file), Format::Vortex)],
        objects: vec![],
        bytes_total: 6,
    };
    let span = Span {
        object: 0,
        offset: 1,
        len: 4,
    };
    let (mut bytes, _) = files.cached(span);
    // A deterministic two-byte prefix, independent of the filesystem's NOWAIT support.
    bytes.as_mut_slice()[..2].copy_from_slice(b"ab");
    let result = files.finish(span, bytes, 2).unwrap();
    assert_eq!(result.as_slice(), b"ab34");
    assert_eq!(files.io(), (1, 4));
}
