//! The files of a table, and how DataFusion's side reads them.

use std::fs::File;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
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
use tokio::runtime::Handle;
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
    Local,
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
#[derive(Clone)]
pub(crate) enum Location {
    Path(PathBuf),
    Object(Arc<dyn ObjectStore>, ListingTableUrl),
}

fn runtime() -> VortexResult<Handle> {
    Handle::try_current().map_err(|_| vortex_err!("a scan needs a Tokio runtime"))
}

fn check(path: &Path, meta: &std::fs::Metadata, object: &Object) -> VortexResult<()> {
    if revision(meta)? != object.revision {
        vortex_bail!("file changed during scan: {}", path.display())
    }
    Ok(())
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

    fn local(path: &Path, metadata: &std::fs::Metadata) -> VortexResult<(Opened, Object, u64)> {
        let format = Format::of(path)
            .ok_or_else(|| vortex_err!("{} is neither .parquet nor .vortex", path.display()))?;
        let object = Object {
            name: path.as_os_str().as_encoded_bytes().to_vec(),
            revision: revision(metadata)?,
        };
        Ok((Opened::new(Place::Local, format), object, metadata.len()))
    }

    async fn open(self) -> VortexResult<(Opened, Object, u64)> {
        match self {
            Self::Path(path) => runtime()?.spawn_blocking(move || {
                let meta = std::fs::metadata(&path).map_err(|e| vortex_err!("{}: {e}", path.display()))?;
                Self::local(&path, &meta)
            })
                .await
                .map_err(|e| vortex_err!("{e}"))?,
            Self::Object(store, url) => {
                let format = Format::of(Path::new(url.prefix().as_ref()))
                    .ok_or_else(|| vortex_err!("{url} is neither .parquet nor .vortex"))?;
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

/// Each position pins one version across executions of the table. Until
/// then its position identifies the slot, even for repeated URLs.
struct Entry {
    location: Location,
    pinned: OnceLock<(Opened, Object, u64)>,
}

/// One descriptor per reader. A short inline read travels with its prefix.
#[derive(Default)]
pub(crate) struct LocalReader {
    handle: Option<(u32, Arc<File>)>,
    #[cfg(target_os = "linux")]
    eligible: bool,
    #[cfg(target_os = "linux")]
    partial: Option<(ByteBufferMut, usize)>,
}

impl LocalReader {
    /// Only these filesystems can check the pinned inode locally.
    pub fn lend(&self) -> Option<Self> {
        #[cfg(target_os = "linux")]
        if self.eligible {
            return Some(Self {
                handle: self.handle.clone(),
                eligible: true,
                partial: None,
            });
        }
        None
    }
}

pub struct Files {
    files: Vec<Entry>,
    pub(crate) objects: Vec<Object>,
}

impl Files {
    pub(crate) fn len(&self) -> usize {
        self.files.len()
    }

    /// Unknown until all lengths are available. Asking never opens a file.
    pub fn bytes_total(&self) -> Option<u64> {
        self.files.iter().try_fold(0u64, |n, e| n.checked_add(e.pinned.get()?.2))
    }

    pub(crate) async fn open(places: Vec<Location>) -> VortexResult<Arc<Self>> {
        let Some(first) = places.first() else {
            vortex_bail!("a table needs a file")
        };
        let initial = first.clone().open().await?;
        let objects = places.iter().enumerate().map(|(i, location)| Object {
            name: match location {
                Location::Path(path) => path.as_os_str().as_encoded_bytes().to_vec(),
                Location::Object(_, url) => url.to_string().into_bytes(),
            },
            revision: i.to_le_bytes().to_vec(),
        }).collect();
        let files = places.into_iter().map(|location| Entry {
            location,
            pinned: OnceLock::new(),
        }).collect();
        let files = Arc::new(Self { files, objects });
        assert!(files.files[0].pinned.set(initial).is_ok());
        Ok(files)
    }

    pub(crate) fn footer(&self, i: usize, session: &VortexSession) -> Option<Cell<Arc<Plan>>> {
        let (file, _, len) = self.files[i].pinned.get()?;
        Some(file.format.open(u32::try_from(i).ok()?, *len, session))
    }

    pub(crate) fn are_local(&self) -> bool {
        self.files.iter().all(|entry| matches!(entry.location, Location::Path(_)))
    }

    /// Open only on the blocking thread performing the read. Concurrent
    /// first readers must all match the version that won publication.
    #[doc(hidden)]
    pub fn read_blocking(&self, span: Span) -> VortexResult<ByteBuffer> {
        self.read_local(span, &mut LocalReader::default())
    }

    pub(crate) fn read_local(&self, span: Span, reader: &mut LocalReader) -> VortexResult<ByteBuffer> {
        Ok(self.try_local(span, reader, true)?.expect("blocking read"))
    }

    // None hands the same read, descriptor and any prefix to the blocking pool.
    pub(crate) fn try_local(
        &self,
        span: Span,
        reader: &mut LocalReader,
        blocking: bool,
    ) -> VortexResult<Option<ByteBuffer>> {
        let entry = &self.files[span.object as usize];
        let Location::Path(path) = &entry.location else {
            vortex_bail!("a file of an object store")
        };
        if reader.handle.as_ref().is_none_or(|(id, _)| *id != span.object) {
            reader.handle = None;
            if !blocking {
                return Ok(None);
            }
            let file = File::open(path).map_err(|e| vortex_err!("{}: {e}", path.display()))?;
            #[cfg(target_os = "linux")]
            {
                // Linux magic.h. Remote and stacked filesystems can revalidate
                // attributes through a server even after a cache hit.
                reader.eligible = rustix::fs::fstatfs(&file)
                    .is_ok_and(|s| matches!(s.f_type, 0xef53 | 0x58465342));
            }
            reader.handle = Some((span.object, Arc::new(file)));
        }
        let (_, local) = reader.handle.as_ref().expect("open local file");
        if !blocking && (span.len == 0 || entry.pinned.get().is_none()) {
            return Ok(None);
        }
        let (file, object, _) = match entry.pinned.get() {
            Some(pin) => {
                if span.len == 0 {
                    check(path, &local.metadata()?, &pin.1)?;
                }
                pin
            }
            None => {
                let meta = local.metadata()?;
                let opened = Location::local(path, &meta)?;
                let pin = entry.pinned.get_or_init(|| opened);
                check(path, &meta, &pin.1)?;
                pin
            }
        };
        if span.len == 0 {
            return Ok(Some(ByteBuffer::empty()));
        }
        let len = span.len as usize;
        let alignment = file.format.alignment();
        #[cfg(target_os = "linux")]
        if !blocking {
            if !reader.eligible {
                return Ok(None);
            }
            let mut buf = ByteBufferMut::zeroed_aligned(len, alignment);
            let n = preadv2(
                local.as_ref(),
                &mut [IoSliceMut::new(buf.as_mut_slice())],
                span.offset,
                ReadWriteFlags::NOWAIT,
            ).unwrap_or(0);
            reader.partial = Some((buf, n));
            if n < len {
                return Ok(None);
            }
        }
        #[cfg(not(target_os = "linux"))]
        if !blocking {
            return Ok(None);
        }
        let result: VortexResult<_> = (|| {
            #[cfg(target_os = "linux")]
            if let Some((mut buf, n)) = reader.partial.take() {
                if n < len {
                    local.read_exact_at(&mut buf.as_mut_slice()[n..], span.offset + n as u64)?;
                }
                return Ok(buf.freeze());
            }
            LocalFileDriver::read_at(local, span.offset, len, alignment).map_err(Into::into)
        })();
        file.reads.fetch_add(1, Relaxed);
        file.bytes_read.fetch_add(len as u64, Relaxed);
        // Only a full NOWAIT hit on an eligible inode can reach this on a poller.
        check(path, &local.metadata()?, object)?;
        result.map(Some)
    }

    /// For the threads of the runtime.
    pub(crate) async fn read(self: &Arc<Self>, span: Span) -> VortexResult<ByteBuffer> {
        let entry = &self.files[span.object as usize];
        if matches!(entry.location, Location::Path(_)) {
            let files = Arc::clone(self);
            return runtime()?.spawn_blocking(move || files.read_blocking(span))
                .await
                .map_err(|e| vortex_err!("{e}"))?;
        }
        let (file, _, _) = match entry.pinned.get() {
            Some(pin) => pin,
            None => {
                let opened = entry.location.clone().open().await?;
                entry.pinned.get_or_init(|| opened)
            }
        };
        let len = span.len as usize;
        if len == 0 {
            return Ok(ByteBuffer::empty());
        }
        let Place::Store { store, meta } = &file.place else {
            unreachable!("local reads run on the blocking pool")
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
        if (&result.meta.e_tag, &result.meta.version, result.meta.size, result.meta.last_modified)
            != (&meta.e_tag, &meta.version, meta.size, meta.last_modified)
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
    pub(crate) async fn validate(self: &Arc<Self>) -> VortexResult<()> {
        self.validate_for(None).await
    }

    // The blocking task must not return an open descriptor into a shared
    // future. Its last poller could have left before the task finishes.
    pub(crate) async fn validate_for(
        self: &Arc<Self>,
        slot: Option<Arc<parking_lot::Mutex<Option<LocalReader>>>>,
    ) -> VortexResult<()> {
        if !self.files.iter().any(|entry| matches!(entry.location, Location::Path(_))) {
            return Ok(());
        }
        loop {
            let files = Arc::clone(self);
            let slot = slot.clone();
            match runtime()?.spawn_blocking(move || {
                // Only a single file has an unambiguous first descriptor.
                if cfg!(target_os = "linux") && files.len() == 1 && let Some(slot) = slot {
                    let mut reader = LocalReader::default();
                    files.read_local(Span { object: 0, offset: 0, len: 0 }, &mut reader)?;
                    if let Some(checked) = reader.lend()
                        && let Some(active) = slot.lock().as_mut()
                    {
                        *active = checked;
                    }
                    return Ok(());
                }
                files.check_local()
            }).await {
                Ok(result) => return result,
                // A partition can move to another runtime after this one shuts down.
                Err(e) if e.is_cancelled() => tokio::task::yield_now().await,
                Err(e) => return Err(vortex_err!("{e}")),
            }
        }
    }

    fn check_local(&self) -> VortexResult<()> {
        for entry in &self.files {
            if let Location::Path(path) = &entry.location
                && let Some((_, object, _)) = entry.pinned.get()
            {
                let meta = std::fs::metadata(path).map_err(|e| vortex_err!("{}: {e}", path.display()))?;
                check(path, &meta, object)?;
            }
        }
        Ok(())
    }

    /// Reads and bytes of its files so far, footers included.
    pub fn io(&self) -> (u64, u64) {
        self.files.iter().filter_map(|entry| entry.pinned.get()).fold((0, 0), |(reads, bytes), (file, _, _)| {
            (
                reads + file.reads.load(Relaxed),
                bytes + file.bytes_read.load(Relaxed),
            )
        })
    }
}

#[cfg(test)]
#[test]
fn local_validation_waits_for_the_blocking_pool() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("open.parquet");
        std::fs::write(&path, [1]).unwrap();
        let files = Files::open(vec![Location::Path(path.clone())]).await.unwrap();
        let (release, wait) = std::sync::mpsc::channel();
        let (started, ready) = tokio::sync::oneshot::channel();
        let busy = tokio::task::spawn_blocking(move || {
            started.send(()).unwrap();
            wait.recv().unwrap()
        });
        ready.await.unwrap();
        let check = files.validate();
        tokio::pin!(check);
        assert!(futures::poll!(&mut check).is_pending());
        std::fs::write(path, [1, 2]).unwrap();
        release.send(()).unwrap();
        busy.await.unwrap();
        assert!(check.await.unwrap_err().to_string().contains("open.parquet"));
    });
}

#[cfg(test)]
#[tokio::test]
async fn reopening_checks_the_identity_before_returning_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("file.parquet");
    std::fs::write(&path, b"one").unwrap();
    let files = Files::open(vec![Location::Path(path.clone())]).await.unwrap();
    std::fs::rename(&path, dir.path().join("old")).unwrap();
    std::fs::write(&path, b"two").unwrap();
    let span = Span { object: 0, offset: 0, len: 3 };
    let error = files.read(span).await.unwrap_err();
    assert!(error.to_string().contains("file.parquet"), "{error}");
    std::fs::remove_file(path).unwrap();
    assert!(files.read(span).await.unwrap_err().to_string().contains("file.parquet"));
}

#[cfg(all(test, target_os = "linux"))]
#[tokio::test]
async fn idle_directory_entries_hold_no_descriptors() {
    let dir = tempfile::tempdir().unwrap();
    let locations = (0..3000u32).map(|i| {
        let path = dir.path().join(format!("{i}.parquet"));
        std::fs::write(&path, i.to_le_bytes()).unwrap();
        Location::Path(path)
    }).collect();
    let files = Files::open(locations).await.unwrap();
    let count = || std::fs::read_dir("/proc/self/fd").unwrap()
        .filter_map(|f| std::fs::read_link(f.ok()?.path()).ok())
        .filter(|p| p.starts_with(dir.path()))
        .count();
    let mut readers = std::array::from_fn::<_, 4, _>(|_| LocalReader::default());
    for object in 0..3000 {
        let span = Span { object, offset: 0, len: 4 };
        let reader = &mut readers[object as usize % 4];
        let bytes = files.read_local(span, reader).unwrap();
        assert_eq!(bytes.as_slice(), object.to_le_bytes());
    }
    assert_eq!(count(), 4);
    drop(readers);
    assert_eq!(count(), 0);
    assert_eq!(files.io().0, 3000);
}

#[cfg(test)]
#[test]
fn local_io_without_a_runtime_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("outside.parquet");
    std::fs::write(&path, b"a").unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
    let files = runtime.block_on(Files::open(vec![Location::Path(path)])).unwrap();
    let error = futures::executor::block_on(files.validate()).unwrap_err();
    assert!(error.to_string().contains("Tokio"));
}

#[cfg(test)]
#[tokio::test]
async fn consecutive_reads_keep_the_descriptor_and_detect_in_place_changes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("file.parquet");
    std::fs::write(&path, b"abc").unwrap();
    let files = Files::open(vec![Location::Path(path.clone())]).await.unwrap();
    let mut reader = LocalReader::default();
    let span = Span { object: 0, offset: 0, len: 1 };
    files.read_local(span, &mut reader).unwrap();
    // The positional read leaves the cursor alone. A reopen would reset it.
    std::io::Seek::seek(&mut reader.handle.as_ref().unwrap().1.as_ref(), std::io::SeekFrom::Start(2)).unwrap();
    files.read_local(span, &mut reader).unwrap();
    assert_eq!(std::io::Seek::stream_position(&mut reader.handle.as_ref().unwrap().1.as_ref()).unwrap(), 2);
    std::fs::write(path, b"abcd").unwrap();
    let error = files.read_local(span, &mut reader).unwrap_err();
    assert!(error.to_string().contains("changed"), "{error}");
}

#[cfg(all(test, target_os = "linux"))]
#[tokio::test]
async fn a_short_inline_read_resumes_on_the_same_descriptor() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("file.parquet");
    std::fs::write(&path, b"abcd").unwrap();
    let files = Files::open(vec![Location::Path(path.clone())]).await.unwrap();
    let mut reader = LocalReader::default();
    let span = Span { object: 0, offset: 0, len: 4 };
    assert!(files.try_local(span, &mut reader, false).unwrap().is_none());
    assert!(reader.handle.is_none());
    files.read_local(span, &mut reader).unwrap();
    let mut buf = ByteBufferMut::zeroed_aligned(4, Format::Parquet.alignment());
    // Distinguish a resumed prefix from a repeated read.
    buf.as_mut_slice()[..2].copy_from_slice(b"AB");
    reader.partial = Some((buf, 2));
    assert_eq!(files.read_local(span, &mut reader).unwrap().as_slice(), b"ABcd");
    assert!(reader.partial.is_none());
    if let Some(mut inline) = reader.lend() {
        std::fs::write(path, b"abcde").unwrap();
        let result = files.try_local(span, &mut inline, false)
            .and_then(|hit| hit.map_or_else(|| files.read_local(span, &mut inline), Ok));
        assert!(result.unwrap_err().to_string().contains("changed"));
    }
}
