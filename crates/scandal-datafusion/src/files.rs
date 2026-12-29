//! The files of a table, and how DataFusion's side reads them.

use std::fs::File;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

#[cfg(target_os = "linux")]
use {std::os::fd::AsRawFd, std::os::unix::fs::FileExt};

use crate::local::LocalFileDriver;
use datafusion::catalog::Session;
use datafusion::datasource::listing::ListingTableUrl;
use object_store::{GetOptions, GetRange, ObjectMeta, ObjectStore, ObjectStoreExt};
use scandal::files::{FileOps, Reader, object_name};
use scandal::format::FileFormat;
use scandal::link::Link;
use scandal::plan::{Cell, Plan, Span};
use scandal::scan::{LinkEstimate, Memory};
use scandal::seam::Load;
use scandal::values::Store;
use tokio::runtime::Handle;
use tokio::sync::Notify;
use vortex_buffer::{Alignment, BufferAllocatorRef, ByteBuffer, ByteBufferMut};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_session::VortexSession;

use crate::Formats;
use crate::Options;
use scandal::format::cache_args;
#[cfg(test)]
use scandal_formats::defaults;

#[derive(Clone, PartialEq, Eq)]
pub(crate) enum Version {
    Local(u64, std::time::SystemTime, [u64; 4]),
    Store(ObjectMeta),
}

impl Version {
    fn local(meta: std::fs::Metadata) -> VortexResult<Self> {
        #[cfg(unix)]
        let id = [
            meta.dev(),
            meta.ino(),
            meta.ctime() as u64,
            meta.ctime_nsec() as u64,
        ];
        #[cfg(not(unix))]
        let id = [0; 4];
        Ok(Self::Local(meta.len(), meta.modified()?, id))
    }

    pub(crate) fn revision(&self) -> Vec<u8> {
        match self {
            Version::Local(len, modified, id) => {
                scandal::files::local_revision(*len, *modified, *id, std::time::SystemTime::now())
            }
            Version::Store(m) => {
                scandal::files::object_revision(m.size, m.e_tag.as_deref(), m.version.as_deref())
                    .unwrap_or_default()
            }
        }
    }

    fn len(&self) -> u64 {
        match self {
            Self::Local(n, ..) => *n,
            Self::Store(meta) => meta.size,
        }
    }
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

    pub(crate) fn format(&self, formats: &Formats) -> VortexResult<Arc<dyn FileFormat>> {
        let path = match self {
            Self::Path(path) => path.as_path(),
            Self::Object(_, url) => Path::new(url.prefix().as_ref()),
        };
        formats
            .of(path)
            .ok_or_else(|| vortex_err!("no registered format for {}", path.display()))
    }
}

pub(crate) struct Local {
    file: Arc<File>,
    alignment: Alignment,
    #[cfg(target_os = "linux")]
    eligible: bool,
    #[cfg(target_os = "linux")]
    partial: Option<(Span, ByteBufferMut)>,
}

pub(crate) type LocalReader = Reader<Local>;

impl FileOps for Local {
    type Location = Location;
    type Version = Version;
    type Context = Files;

    fn version(&self, _: &Location) -> VortexResult<Version> {
        Version::local(self.file.metadata()?)
    }

    fn lend(&self) -> Option<Self> {
        #[cfg(target_os = "linux")]
        if self.eligible {
            return Some(Self {
                file: Arc::clone(&self.file),
                alignment: self.alignment,
                eligible: true,
                partial: None,
            });
        }
        None
    }

    fn open(files: &Self::Context, location: &Location) -> VortexResult<(Self, Version)> {
        let Location::Path(path) = location else {
            vortex_bail!("not a local file")
        };
        let file = File::open(path).map_err(|e| vortex_err!("{}: {e}", path.display()))?;
        let version = Version::local(file.metadata()?)?;
        let handle = Self {
            alignment: files.alignment(location),
            // Only ext4 and XFS can use this inline metadata check.
            #[cfg(target_os = "linux")]
            eligible: rustix::fs::fstatfs(&file)
                .is_ok_and(|s| matches!(s.f_type, 0xef53 | 0x58465342)),
            #[cfg(target_os = "linux")]
            partial: None,
            file: Arc::new(file),
        };
        Ok((handle, version))
    }

    fn read(
        &mut self,
        files: &Self::Context,
        span: Span,
        wait: bool,
    ) -> VortexResult<Option<ByteBuffer>> {
        let len = span.len as usize;
        #[cfg(target_os = "linux")]
        if !wait {
            if !self.eligible {
                return Ok(None);
            }
            self.partial = None;
            let mut buf =
                ByteBufferMut::with_capacity_aligned_in(len, self.alignment, files.6.clone());
            let iov = libc::iovec {
                iov_base: buf.spare_capacity_mut()[..len].as_mut_ptr().cast(),
                iov_len: len,
            };
            let offset = libc::off_t::try_from(span.offset)?;
            // SAFETY: iov describes the exclusive spare slice above, and
            // the descriptor and buffer stay live through the syscall.
            let rc =
                unsafe { libc::preadv2(self.file.as_raw_fd(), &iov, 1, offset, libc::RWF_NOWAIT) };
            let n = if rc < 0 {
                let error = std::io::Error::last_os_error();
                match error.raw_os_error() {
                    Some(libc::EAGAIN | libc::EINTR) => {}
                    Some(libc::EOPNOTSUPP | libc::ENOSYS) => self.eligible = false,
                    _ => return Err(error.into()),
                }
                0
            } else {
                usize::try_from(rc)?
            };
            // SAFETY: preadv2 initialized exactly this prefix (at most len).
            unsafe { buf.set_len(n) };
            if n == len {
                return Ok(Some(buf.freeze()));
            }
            self.partial = Some((span, buf));
            return Ok(None);
        }
        #[cfg(not(target_os = "linux"))]
        if !wait {
            return Ok(None);
        }
        #[cfg(target_os = "linux")]
        if let Some((prefix, mut buf)) = self.partial.take()
            && prefix == span
        {
            let n = buf.len();
            buf.push_n(0, len - n);
            self.file
                .read_exact_at(&mut buf.as_mut_slice()[n..], span.offset + n as u64)?;
            return Ok(Some(buf.freeze()));
        }
        Ok(Some(LocalFileDriver::read_at(
            &self.file,
            span.offset,
            len,
            self.alignment,
            files.6.clone(),
        )?))
    }
}

async fn joined<T: 'static>(calls: &mut tokio::task::JoinSet<T>) -> VortexResult<T> {
    calls
        .join_next()
        .await
        .transpose()
        .map_err(|e| vortex_err!("{e}"))?
        .ok_or_else(|| vortex_err!("missing I/O task"))
}

// Tie a pending network call or wake to its originating runtime. A
// poller on a second runtime sees shutdown as a cancelled join.
async fn on<T: Send + 'static>(
    runtime: &Handle,
    task: impl Future<Output = VortexResult<T>> + Send + 'static,
) -> VortexResult<T> {
    let mut calls = tokio::task::JoinSet::new();
    calls.spawn_on(task, runtime);
    joined(&mut calls).await?
}

struct Progress(Notify);

impl std::task::Wake for Progress {
    fn wake(self: Arc<Self>) {
        self.0.notify_one()
    }
}

pub(crate) type Selection = (Arc<dyn FileFormat>, Options);
pub(crate) type Directory = scandal::files::Files<Location, Version>;
enum Footers {
    Files(Vec<OnceLock<Cell<Arc<Plan>>>>, Option<Arc<dyn FileFormat>>),
    Snapshot(Alignment),
}

pub struct Files(
    pub(crate) Directory,
    pub(crate) Arc<Store>,
    pub(crate) Arc<Link>,
    Footers,
    bool, // May a pull require blocking I/O?
    pub(crate) Formats,
    BufferAllocatorRef,
);

impl Files {
    pub(crate) fn is_file_listing(&self) -> bool {
        matches!(self.3, Footers::Files(..))
    }

    pub(crate) fn len(&self) -> usize {
        self.0.locations.len()
    }
    pub fn io(&self) -> (u64, u64) {
        self.0.io()
    }

    pub fn bytes_total(&self) -> Option<u64> {
        (0..self.len()).try_fold(0u64, |n, i| n.checked_add(self.0.version(i)?.len()))
    }

    #[cfg(test)]
    pub(crate) async fn open(places: Vec<Location>) -> VortexResult<Arc<Self>> {
        let files = Self::new(
            places,
            Store::new(usize::MAX),
            None,
            defaults(),
            BufferAllocatorRef::static_ref().clone(),
        )?;
        files
            .read(Span {
                object: 0,
                offset: 0,
                len: 0,
            })
            .await?;
        Ok(files)
    }

    pub(crate) fn new(
        places: Vec<Location>,
        store: Arc<Store>,
        table: Option<Selection>,
        formats: Formats,
        allocator: BufferAllocatorRef,
    ) -> VortexResult<Arc<Self>> {
        if places.is_empty() {
            vortex_bail!("a table needs a file")
        }
        let (reader, args) = match table {
            Some((reader, options)) => (Some(reader), cache_args(&options)),
            None => (None, vec![]),
        };
        let footers = Footers::Files(vec![OnceLock::new(); places.len()], reader);
        Ok(Self::build(
            Self::directory(places, &args),
            store,
            footers,
            formats,
            allocator,
        ))
    }

    pub(crate) fn directory(places: Vec<Location>, args: &[String]) -> Directory {
        Directory::new(places, |location| match location {
            Location::Path(path) => object_name(path.as_os_str().as_encoded_bytes(), args),
            Location::Object(_, url) => object_name(url.to_string().as_bytes(), args),
        })
    }
    pub(crate) fn snapshot(
        list: Directory,
        store: Arc<Store>,
        formats: Formats,
        allocator: BufferAllocatorRef,
    ) -> Arc<Self> {
        Self::build(
            list,
            store,
            Footers::Snapshot(formats.max_alignment()),
            formats,
            allocator,
        )
    }
    fn build(
        list: Directory,
        store: Arc<Store>,
        footers: Footers,
        formats: Formats,
        allocator: BufferAllocatorRef,
    ) -> Arc<Self> {
        let places = &list.locations;
        let link = if places.iter().all(|p| matches!(p, Location::Path(_))) {
            LinkEstimate::LOCAL_DISK
        } else {
            LinkEstimate::OBJECT_STORE
        };
        let blocking = places.iter().any(|p| matches!(p, Location::Path(_)));
        Arc::new(Self(
            list,
            store,
            Arc::new(Link::new(link)),
            footers,
            blocking,
            formats,
            allocator,
        ))
    }

    pub(crate) fn footer(&self, i: usize, session: &VortexSession) -> Option<Cell<Arc<Plan>>> {
        self.open_footer(i, session, None)
    }

    fn open_footer(
        &self,
        i: usize,
        session: &VortexSession,
        supplied: Option<Span>,
    ) -> Option<Cell<Arc<Plan>>> {
        // Another occurrence may have opened this path. Publish under
        // this occurrence's number even if it needed no discovery read.
        let version = self.0.version(i)?;
        self.0.publish(i, version.revision());
        let object = u32::try_from(i).ok()?;
        let tail = supplied.unwrap_or_else(|| match &self.0.locations[i] {
            Location::Path(_) => Span::trailer(object, version.len()),
            Location::Object(..) => {
                Span::first(object, version.len(), self.len(), self.2.estimate())
            }
        });
        let Footers::Files(cells, _) = &self.3 else {
            return None;
        };
        let reader = self.reader(&self.0.locations[i])?;
        Some(cells[i].get_or_init(|| reader.open(tail, session)).clone())
    }

    fn reader(&self, location: &Location) -> Option<Arc<dyn FileFormat>> {
        match &self.3 {
            Footers::Files(_, Some(reader)) => Some(Arc::clone(reader)),
            Footers::Files(_, None) => location.format(&self.5).ok(),
            Footers::Snapshot(_) => None,
        }
    }

    fn alignment(&self, location: &Location) -> Alignment {
        match self.3 {
            Footers::Snapshot(alignment) => alignment,
            _ => self
                .reader(location)
                .map_or(Alignment::none(), |f| f.alignment()),
        }
    }

    pub(crate) fn are_local(&self) -> bool {
        self.0
            .locations
            .iter()
            .all(|entry| matches!(entry, Location::Path(_)))
    }

    pub(crate) fn read_local(
        &self,
        span: Span,
        reader: &mut LocalReader,
    ) -> VortexResult<ByteBuffer> {
        self.try_local(span, reader, true)?
            .ok_or_else(|| vortex_err!("local file declined a blocking read"))
    }

    pub(crate) fn try_local(
        &self,
        span: Span,
        reader: &mut LocalReader,
        wait: bool,
    ) -> VortexResult<Option<ByteBuffer>> {
        reader.read(&self.0, self, span, wait)
    }

    pub(crate) async fn pin_positions(self: &Arc<Self>) -> VortexResult<()> {
        futures::future::try_join_all(self.0.locations.iter().enumerate().map(
            |(i, loc)| async move {
                if let Location::Object(store, url) = loc {
                    let meta = store
                        .head(url.prefix())
                        .await
                        .map_err(|e| vortex_err!("{url}: {e}"))?;
                    self.0.pin(i, Version::Store(meta))?;
                } else if self.0.version(i).is_none() {
                    self.read(Span {
                        object: u32::try_from(i)?,
                        offset: 0,
                        len: 0,
                    })
                    .await?;
                }
                Ok::<_, vortex_error::VortexError>(())
            },
        ))
        .await?;
        self.validate(None).await
    }

    // Discovery and caller-driven Gather. Load and Scan enter drive before the pull.
    pub(crate) async fn read(self: &Arc<Self>, span: Span) -> VortexResult<ByteBuffer> {
        let files = Arc::clone(self);
        let call = async move { files.start(span).await };
        match self.0.locations[span.object as usize] {
            Location::Object(..) => on(&runtime()?, call).await,
            Location::Path(_) => self.drive(call).await,
        }
    }

    pub(crate) async fn start(self: &Arc<Self>, span: Span) -> VortexResult<ByteBuffer> {
        let i = span.object as usize;
        let location = &self.0.locations[i];
        let Location::Object(store, url) = location else {
            let bytes = self.read_local(span, &mut LocalReader::default())?;
            if self.0.pinned[i].get().is_none()
                && let Some(version) = self.0.version(i)
            {
                self.0.publish(i, version.revision());
            }
            return Ok(bytes);
        };
        let alignment = self.alignment(location);
        // When the plan already knows the range, the response itself
        // pins the version. Only a discovery request needs a HEAD.
        if span.len == 0 {
            if self.0.version(i).is_none() {
                let meta = store
                    .head(url.prefix())
                    .await
                    .map_err(|e| vortex_err!("{url}: {e}"))?;
                self.0.pin(i, Version::Store(meta))?;
            }
            return Ok(ByteBuffer::empty());
        }
        let mut options = GetOptions::default();
        if let Some(Version::Store(meta)) = self.0.version(i) {
            options.if_match = meta.e_tag.clone();
            options.version = meta.version.clone();
        }
        self.0.issue(span);
        let range = span.offset..span.offset + u64::from(span.len);
        options.range = Some(GetRange::Bounded(range.clone()));
        let result = store
            .get_opts(url.prefix(), options)
            .await
            .map_err(|e| vortex_err!("{url}: {e}"))?;
        let observed = Version::Store(result.meta.clone());
        if result.range != range {
            vortex_bail!("{url}: {:?} came for {range:?}", result.range)
        }
        let bytes = result
            .bytes()
            .await
            .map_err(|e| vortex_err!("{url}: {e}"))?;
        let version = self.0.pin(i, observed)?;
        if self.0.pinned[i].get().is_none() {
            self.0.publish(i, version.revision());
        }
        Ok(self.store_bytes(ByteBuffer::from(bytes), alignment))
    }

    fn store_bytes(&self, bytes: ByteBuffer, alignment: Alignment) -> ByteBuffer {
        if self.6.ptr_eq(BufferAllocatorRef::static_ref()) {
            bytes.aligned(alignment)
        } else {
            ByteBufferMut::copy_from_aligned_in(bytes.as_slice(), alignment, self.6.clone())
                .freeze()
        }
    }

    // Whole metadata and footer suffixes both discover the revision
    // with the GET. Keep the body on the same runtime as the headers.
    async fn discover(
        self: &Arc<Self>,
        i: usize,
        suffix: bool,
    ) -> VortexResult<(Span, ByteBuffer)> {
        let files = Arc::clone(self);
        on(&runtime()?, async move {
            let location = &files.0.locations[i];
            let Location::Object(store, url) = location else {
                unreachable!()
            };
            let options = GetOptions {
                range: suffix.then_some(GetRange::Suffix(Span::TRAILER_BYTES)),
                ..Default::default()
            };
            let started = crate::host::now();
            let result = store
                .get_opts(url.prefix(), options)
                .await
                .map_err(|e| vortex_err!("{url}: {e}"))?;
            let size = result.meta.size;
            let object = u32::try_from(i)?;
            let span = if suffix {
                Span::trailer(object, size)
            } else {
                Span {
                    object,
                    offset: 0,
                    len: size.try_into()?,
                }
            };
            if result.range != (span.offset..size) {
                vortex_bail!("{url}: {:?} came for {span:?}", result.range)
            }
            files.0.pin(i, Version::Store(result.meta.clone()))?;
            files.0.issue(span);
            let bytes = result
                .bytes()
                .await
                .map_err(|e| vortex_err!("{url}: {e}"))?;
            files.2.land(span.len.into(), started, crate::host::now());
            let bytes = ByteBuffer::from(bytes);
            Ok((
                span,
                if suffix {
                    files.store_bytes(bytes, files.alignment(location))
                } else {
                    files.store_bytes(bytes, Alignment::none())
                },
            ))
        })
        .await
    }

    pub(crate) async fn whole<T: Send + Sync + 'static>(
        self: &Arc<Self>,
        session: &VortexSession,
        bank: Arc<Memory>,
        cell: impl FnOnce(u64, LinkEstimate) -> VortexResult<Cell<T>>,
    ) -> VortexResult<Arc<T>> {
        let body = match &self.0.locations[0] {
            Location::Object(..) if self.0.version(0).is_some() => None,
            Location::Object(..) => Some(self.discover(0, false).await?),
            Location::Path(_) => {
                self.read(Span {
                    object: 0,
                    offset: 0,
                    len: 0,
                })
                .await?;
                None
            }
        };
        let version = self
            .0
            .version(0)
            .ok_or_else(|| vortex_err!("missing metadata version"))?;
        self.0.publish(0, version.revision());
        let root = cell(version.len(), self.2.estimate())?;
        let (mut load, progress) = self.loader(&root, session, bank);
        if let Some((span, body)) = body {
            load.supply(span, body);
        }
        self.bind_load(load, progress).await
    }

    pub(crate) fn loader<T: Send + Sync + 'static>(
        &self,
        root: &Cell<T>,
        session: &VortexSession,
        bank: Arc<Memory>,
    ) -> (Load<T>, Arc<Notify>) {
        let progress = Arc::new(Notify::new());
        let wake = Arc::clone(&progress);
        let load = Load::with_bank(root, session, &[], bank, move || wake.notify_one());
        let load = load.with_link(
            Some(Arc::clone(&self.1)),
            Arc::clone(&self.2),
            crate::host::now,
            Arc::clone(&self.0.pinned),
        );
        (load, progress)
    }

    pub(crate) async fn bind_load<T: Send + Sync + 'static>(
        self: &Arc<Self>,
        load: Load<T>,
        progress: Arc<Notify>,
    ) -> VortexResult<Arc<T>> {
        // Aborting a blocking job cannot interrupt a running poll. Only
        // the planning future owns this flag, even during that poll.
        let live = Arc::new(());
        let flag = Arc::downgrade(&live);
        let files = Arc::clone(self);
        let task = async move {
            let read = async |span| {
                if flag.strong_count() == 0 {
                    vortex_bail!("planning cancelled")
                }
                files.start(span).await
            };
            load.run_async(read, || progress.notified()).await
        };
        if self.4 {
            self.drive(task).await
        } else {
            on(&runtime()?, task).await
        }
    }

    // A mixed listing can name a local file on any pull. Enter the pool
    // before polling. Give the thread back on a network or credit wait,
    // even on a runtime with a single blocking thread.
    pub(crate) async fn drive<T: Send + 'static>(
        &self,
        task: impl Future<Output = VortexResult<T>> + Send + 'static,
    ) -> VortexResult<T> {
        if !self.4 {
            return task.await;
        }
        let mut calls = tokio::task::JoinSet::new();
        let mut task = Box::pin(task);
        let runtime = runtime()?;
        let wake = Arc::new(Progress(Notify::new()));
        loop {
            let waker = std::task::Waker::from(Arc::clone(&wake));
            calls.spawn_blocking_on(
                move || {
                    let poll = task
                        .as_mut()
                        .poll(&mut std::task::Context::from_waker(&waker));
                    (task, poll)
                },
                &runtime,
            );
            let (pending, poll) = joined(&mut calls).await?;
            if let std::task::Poll::Ready(result) = poll {
                return result;
            }
            task = pending;
            let waiting = Arc::clone(&wake);
            on(&runtime, async move {
                waiting.0.notified().await;
                Ok(())
            })
            .await?;
        }
    }

    /// A suffix response pins the revision just like HEAD. When the parsed footer might already be
    /// shared, discover only the revision and let Load check for reuse.
    pub(crate) async fn load(
        self: &Arc<Self>,
        i: usize,
        session: &VortexSession,
        bank: Arc<Memory>,
    ) -> VortexResult<Arc<Plan>> {
        let location = &self.0.locations[i];
        let object = u32::try_from(i)?;
        let trailer = if matches!(location, Location::Object(..))
            && self.1.is_empty()
            && self.reader(location).is_some_and(|f| f.trailer())
            && self.0.version(i).is_none()
        {
            Some(self.discover(i, true).await?)
        } else {
            self.read(Span {
                object,
                offset: 0,
                len: 0,
            })
            .await?;
            None
        };
        let root = self
            .open_footer(i, session, trailer.as_ref().map(|t| t.0))
            .ok_or_else(|| vortex_err!("missing schema footer"))?;
        let (mut load, progress) = self.loader(&root, session, bank);
        if let Some((span, bytes)) = trailer {
            load.supply(span, bytes);
        }
        self.bind_load(load, progress)
            .await
            .map(Arc::unwrap_or_clone)
    }

    /// Local files may change while they are open. A store says so itself with each read.
    // The blocking task must not return an open descriptor into a shared
    // future. Its last poller could have left before the task finishes.
    pub(crate) async fn validate(
        self: &Arc<Self>,
        slot: Option<Arc<crate::host::Checked>>,
    ) -> VortexResult<()> {
        if !self
            .0
            .locations
            .iter()
            .any(|entry| matches!(entry, Location::Path(_)))
        {
            return Ok(());
        }
        loop {
            let files = Arc::clone(self);
            let slot = slot.clone();
            match runtime()?
                .spawn_blocking(move || {
                    // Only a single file has an unambiguous first descriptor.
                    if cfg!(target_os = "linux")
                        && files.len() == 1
                        && let Some(slot) = slot
                    {
                        let mut reader = LocalReader::default();
                        files.read_local(
                            Span {
                                object: 0,
                                offset: 0,
                                len: 0,
                            },
                            &mut reader,
                        )?;
                        if let Some(checked) = reader.lend() {
                            slot.offer(checked);
                        }
                        return Ok(());
                    }
                    files.check_local()
                })
                .await
            {
                Ok(result) => return result,
                // A partition can move to another runtime after this one shuts down.
                Err(e) if e.is_cancelled() => tokio::task::yield_now().await,
                Err(e) => return Err(vortex_err!("{e}")),
            }
        }
    }

    fn check_local(&self) -> VortexResult<()> {
        for (i, entry) in self.0.locations.iter().enumerate() {
            if let Location::Path(path) = entry
                && self.0.version(i).is_some()
            {
                let meta =
                    std::fs::metadata(path).map_err(|e| vortex_err!("{}: {e}", path.display()))?;
                self.0.pin(i, Version::local(meta)?)?;
            }
        }
        Ok(())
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
        let files = Files::open(vec![Location::Path(path.clone())])
            .await
            .unwrap();
        let (release, wait) = std::sync::mpsc::channel();
        let (started, ready) = tokio::sync::oneshot::channel();
        let busy = tokio::task::spawn_blocking(move || {
            started.send(()).unwrap();
            wait.recv().unwrap()
        });
        ready.await.unwrap();
        let check = files.validate(None);
        tokio::pin!(check);
        assert!(futures::poll!(&mut check).is_pending());
        std::fs::write(path, [1, 2]).unwrap();
        release.send(()).unwrap();
        busy.await.unwrap();
        assert!(
            check
                .await
                .unwrap_err()
                .to_string()
                .contains("open.parquet")
        );
    });
}

#[cfg(test)]
#[tokio::test]
async fn reopening_checks_the_identity_before_returning_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("file.parquet");
    std::fs::write(&path, b"one").unwrap();
    let files = Files::open(vec![Location::Path(path.clone())])
        .await
        .unwrap();
    let span = Span {
        object: 0,
        offset: 0,
        len: 3,
    };
    let mut reader = LocalReader::default();
    files.read_local(span, &mut reader).unwrap();
    std::fs::rename(&path, dir.path().join("old")).unwrap();
    std::fs::write(&path, b"two").unwrap();
    // Equal ordinals in two binds must never share a handle.
    let fresh = Files::open(vec![Location::Path(path.clone())])
        .await
        .unwrap();
    assert_eq!(
        fresh.read_local(span, &mut reader).unwrap().as_slice(),
        b"two"
    );
    let error = files.read(span).await.unwrap_err();
    assert!(error.to_string().contains("file.parquet"), "{error}");
    std::fs::remove_file(path).unwrap();
    assert!(
        files
            .read(span)
            .await
            .unwrap_err()
            .to_string()
            .contains("file.parquet")
    );
}

#[cfg(all(test, target_os = "linux"))]
#[tokio::test]
async fn idle_directory_entries_hold_no_descriptors() {
    let dir = tempfile::tempdir().unwrap();
    let locations = (0..3000u32)
        .map(|i| {
            let path = dir.path().join(format!("{i}.parquet"));
            std::fs::write(&path, i.to_le_bytes()).unwrap();
            Location::Path(path)
        })
        .collect();
    let files = Files::open(locations).await.unwrap();
    let count = || {
        std::fs::read_dir("/proc/self/fd")
            .unwrap()
            .filter_map(|f| std::fs::read_link(f.ok()?.path()).ok())
            .filter(|p| p.starts_with(dir.path()))
            .count()
    };
    let mut readers = std::array::from_fn::<_, 4, _>(|_| LocalReader::default());
    for object in 0..3000 {
        let span = Span {
            object,
            offset: 0,
            len: 4,
        };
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
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let files = runtime
        .block_on(Files::open(vec![Location::Path(path)]))
        .unwrap();
    let error = futures::executor::block_on(files.validate(None)).unwrap_err();
    assert!(error.to_string().contains("Tokio"));
}

#[cfg(test)]
#[tokio::test]
async fn consecutive_reads_keep_the_descriptor_and_detect_in_place_changes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("file.parquet");
    std::fs::write(&path, b"abc").unwrap();
    let files = Files::open(vec![Location::Path(path.clone())])
        .await
        .unwrap();
    let mut reader = LocalReader::default();
    let span = Span {
        object: 0,
        offset: 0,
        len: 1,
    };
    files.read_local(span, &mut reader).unwrap();
    files.read_local(span, &mut reader).unwrap();
    std::fs::write(path, b"abcd").unwrap();
    let error = files.read_local(span, &mut reader).unwrap_err();
    assert!(error.to_string().contains("changed"), "{error}");
    assert!(reader.lend().is_none());
}

#[cfg(all(test, target_os = "linux"))]
#[tokio::test]
async fn a_short_inline_read_resumes_on_the_same_descriptor() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("file.parquet");
    std::fs::write(&path, b"abcd").unwrap();
    let files = Files::open(vec![Location::Path(path.clone())])
        .await
        .unwrap();
    let mut reader = LocalReader::default();
    let span = Span {
        object: 0,
        offset: 0,
        len: 4,
    };
    assert!(files.try_local(span, &mut reader, false).unwrap().is_none());
    assert!(reader.lend().is_none());
    files.read_local(span, &mut reader).unwrap();
    let mut buf = ByteBufferMut::zeroed_aligned(2, Alignment::none());
    // Distinguish a resumed prefix from a repeated read.
    buf.as_mut_slice()[..2].copy_from_slice(b"AB");
    let (mut local, _) = Local::open(&files, &files.0.locations[0]).unwrap();
    local.partial = Some((span, buf.clone()));
    assert_eq!(
        local.read(&files, span, true).unwrap().unwrap().as_slice(),
        b"ABcd"
    );
    local.partial = Some((span, buf));
    let other = Span {
        offset: 1,
        len: 3,
        ..span
    };
    assert_eq!(
        local.read(&files, other, true).unwrap().unwrap().as_slice(),
        b"bcd"
    );
    if let Some(mut inline) = reader.lend() {
        std::fs::write(path, b"abcde").unwrap();
        let result = files
            .try_local(span, &mut inline, false)
            .and_then(|hit| hit.map_or_else(|| files.read_local(span, &mut inline), Ok));
        assert!(result.unwrap_err().to_string().contains("changed"));
    }
}

#[cfg(test)]
#[tokio::test]
async fn truncation_on_a_held_handle_reports_the_revision_change() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("truncate.parquet");
    std::fs::write(&path, b"1234").unwrap();
    let files = Files::open(vec![Location::Path(path.clone())])
        .await
        .unwrap();
    let span = Span {
        object: 0,
        offset: 0,
        len: 4,
    };
    let mut reader = LocalReader::default();
    files.read_local(span, &mut reader).unwrap();
    File::create(path).unwrap();
    let error = files.read_local(span, &mut reader).unwrap_err();
    assert!(error.to_string().contains("changed since bind"), "{error}");
}

#[test]
fn weak_validators_never_identify_reusable_bytes() {
    let revision = |tag: &str, version: Option<&str>| {
        Version::Store(ObjectMeta {
            location: "one.parquet".into(),
            last_modified: Default::default(),
            size: 100,
            e_tag: Some(tag.into()),
            version: version.map(str::to_owned),
        })
        .revision()
    };
    for tag in ["", " ", "*", " W/\"weak\""] {
        assert!(revision(tag, None).is_empty());
    }
    assert!(!revision("strong", None).is_empty());
    assert_ne!(revision("*", Some("a")), revision("*", Some("b")));
}

#[cfg(all(test, unix))]
#[test]
fn both_local_clocks_must_have_advanced() {
    let old = std::time::UNIX_EPOCH;
    let now = std::time::SystemTime::now();
    let version = |mtime, ctime: std::time::SystemTime| {
        let t = ctime.duration_since(old).unwrap();
        Version::Local(1, mtime, [1, 1, t.as_secs(), t.subsec_nanos().into()]).revision()
    };
    assert!(version(now, old).is_empty());
    assert!(version(old, now).is_empty());
    assert!(!version(old, old).is_empty());
}

#[cfg(test)]
#[test]
fn a_bind_takes_no_credit_in_the_pool_queue() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("input.parquet");
        std::fs::write(&path, [3]).unwrap();
        let url = ListingTableUrl::parse("memory://bucket/input.parquet").unwrap();
        let store = Arc::new(object_store::memory::InMemory::new());
        store.put(url.prefix(), vec![4].into()).await.unwrap();
        let files = Files::open(vec![Location::Path(path), Location::Object(store, url)])
            .await
            .unwrap();
        let (release, wait) = std::sync::mpsc::channel();
        let (started, ready) = tokio::sync::oneshot::channel();
        let busy = tokio::task::spawn_blocking(move || {
            started.send(()).unwrap();
            let _ = wait.recv();
        });
        ready.await.unwrap();
        let bank = Memory::new(2);
        let byte = |object| Span {
            object,
            offset: 0,
            len: 1,
        };
        let root = Cell::read((byte(0), byte(1)), |(a, b)| {
            Ok(scandal::plan::Step::Ready(a[0] + b[0], 1))
        });
        let load = Load::with_bank(
            &root,
            &crate::default_scandal_session(),
            &[],
            bank.clone(),
            || {},
        );
        let bind = files.bind_load(load, Arc::new(Notify::new()));
        tokio::pin!(bind);
        assert!(futures::poll!(&mut bind).is_pending());
        assert_eq!(bank.drawn(), 0);
        release.send(()).unwrap();
        busy.await.unwrap();
        assert_eq!(*bind.await.unwrap(), 7);
        assert_eq!(bank.drawn(), 0);
    });
}

#[cfg(test)]
#[test]
fn a_dropped_bind_stops_between_local_reads() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("input.parquet");
        std::fs::write(&path, [3, 4]).unwrap();
        let files = Files::open(vec![Location::Path(path)]).await.unwrap();
        let bank = Memory::new(2);
        let first = Span {
            object: 0,
            offset: 0,
            len: 1,
        };
        let (started, ready) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let pause = parking_lot::Mutex::new(Some((started, wait)));
        let root = Cell::read(vec![first], move |parts| {
            if let Some((started, wait)) = pause.lock().take() {
                started.send(()).unwrap();
                wait.recv().unwrap();
                return Ok(scandal::plan::Step::More(vec![Span { offset: 1, ..first }]));
            }
            Ok(scandal::plan::Step::Ready(parts.len(), 1))
        });
        let load = Load::with_bank(
            &root,
            &crate::default_scandal_session(),
            &[],
            bank.clone(),
            || {},
        );
        let mut bind = Box::pin(files.bind_load(load, Arc::new(Notify::new())));
        assert!(futures::poll!(&mut bind).is_pending());
        ready.await.unwrap();
        let reads = files.io();
        drop(bind);
        release.send(()).unwrap();
        tokio::task::spawn_blocking(|| ()).await.unwrap();
        assert_eq!(files.io(), reads);
        assert_eq!(bank.drawn(), 0);
    });
}

#[cfg(test)]
#[test]
fn a_pending_bind_observes_runtime_shutdown() {
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
    };
    let a = runtime();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("input.parquet");
    std::fs::write(&path, [3]).unwrap();
    let files = a.block_on(Files::open(vec![Location::Path(path)])).unwrap();
    let (started, ready) = tokio::sync::oneshot::channel();
    let mut bind = Box::pin(files.drive(async move {
        started.send(()).unwrap();
        std::future::pending::<VortexResult<()>>().await
    }));
    a.block_on(async {
        assert!(futures::poll!(&mut bind).is_pending());
        ready.await.unwrap();
    });
    drop(a);
    runtime().block_on(async {
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(2), bind)
                .await
                .unwrap()
                .is_err()
        );
    });
}

#[test]
fn positions_do_not_cross_tables_in_one_file() {
    let token = |key: &str, name: &str| {
        let files = Files::new(
            vec![Location::Path("one.db".into())],
            Store::new(usize::MAX),
            Some((
                defaults().named("parquet").unwrap(),
                Options::from([(key.into(), name.into())]),
            )),
            defaults(),
            BufferAllocatorRef::static_ref().clone(),
        )
        .unwrap();
        files
            .0
            .pin(0, Version::Local(42, std::time::UNIX_EPOCH, [0; 4]))
            .unwrap();
        files.0.position_revision(|_| vec![1]).unwrap()
    };
    assert_ne!(token("table", "t1"), token("table", "t2"));
    assert_ne!(token("a", "x"), token("b", "x"));
}
