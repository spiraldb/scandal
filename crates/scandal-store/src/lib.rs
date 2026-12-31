//! Shared storage and range reads for asynchronous hosts.

use std::fs::File;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

#[cfg(target_os = "linux")]
use {std::os::fd::AsRawFd, std::os::unix::fs::FileExt};

use crate::local::LocalFileDriver;
#[path = "../../local.rs"]
mod local;
#[cfg(test)]
mod local_tests;
pub mod lookup;
#[cfg(test)]
mod tests;
use scandal::scan::Read;
use std::time::Instant;
use url::Url;

pub fn now() -> u64 {
    static STARTED: OnceLock<Instant> = OnceLock::new();
    u64::try_from(STARTED.get_or_init(Instant::now).elapsed().as_nanos()).unwrap_or(u64::MAX)
}

#[derive(Clone)]
pub struct ObjectUrl(Url, object_store::path::Path, bool);

impl ObjectUrl {
    pub fn new(url: Url, path: object_store::path::Path) -> Self {
        Self(url, path, false)
    }

    /// The host owns its store registry and its error reporting policy.
    pub fn with_store_errors(mut self) -> Self {
        self.2 = true;
        self
    }

    fn error(&self, error: object_store::Error) -> vortex_error::VortexError {
        if self.2 {
            return vortex_err!("{self}: {error}");
        }
        let reason = match error {
            object_store::Error::NotFound { .. } => "object not found",
            object_store::Error::PermissionDenied { .. } => "access denied",
            object_store::Error::Unauthenticated { .. } => "authentication failed",
            object_store::Error::Precondition { .. } => "object revision changed",
            _ => "object read failed",
        };
        vortex_err!("{reason} for {self}")
    }

    pub fn listed_url(base: &Url, entry: &ObjectMeta) -> VortexResult<Url> {
        let mut url = base.clone();
        url.path_segments_mut()
            .map_err(|_| vortex_err!("invalid storage path"))?
            .clear()
            .extend(entry.location.parts().map(|p| p.as_ref().to_owned()));
        Ok(url)
    }

    pub fn prefix(&self) -> &object_store::path::Path {
        &self.1
    }
    pub fn get_url(&self) -> &Url {
        &self.0
    }
}
impl std::fmt::Display for ObjectUrl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

use futures::TryStreamExt;
use object_store::{GetOptions, GetRange, GetResult, ObjectMeta, ObjectStore, ObjectStoreExt};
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

use scandal::format::cache_args;
use scandal::format::{Formats, Options};
#[cfg(test)]
use scandal_formats::defaults;

#[derive(Clone, PartialEq, Eq)]
pub enum Version {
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

    pub fn revision(&self) -> Vec<u8> {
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
#[derive(Clone)]
pub enum Location {
    Path(PathBuf),
    Object(Arc<dyn ObjectStore>, ObjectUrl),
}

fn runtime() -> VortexResult<Handle> {
    Handle::try_current().map_err(|_| vortex_err!("a scan needs a Tokio runtime"))
}

impl Location {
    pub fn format(&self, formats: &Formats) -> VortexResult<Arc<dyn FileFormat>> {
        let path = match self {
            Self::Path(path) => path.as_path(),
            Self::Object(_, url) => Path::new(url.prefix().as_ref()),
        };
        formats
            .of(path)
            .ok_or_else(|| vortex_err!("no registered format for {}", path.display()))
    }
}

pub struct Local {
    file: Arc<File>,
    alignment: Alignment,
    #[cfg(target_os = "linux")]
    eligible: bool,
    #[cfg(target_os = "linux")]
    partial: Option<(Span, ByteBufferMut)>,
}

pub type LocalReader = Reader<Local>;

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

pub type Selection = (Arc<dyn FileFormat>, Options);
pub type Directory = scandal::files::Files<Location, Version>;
enum Footers {
    Files(Vec<OnceLock<Cell<Arc<Plan>>>>, Option<Arc<dyn FileFormat>>),
    Snapshot(Alignment),
}

pub struct Files(
    pub Directory,
    pub Arc<Store>,
    pub Arc<Link>,
    Footers,
    bool, // May a pull require blocking I/O?
    pub Formats,
    BufferAllocatorRef,
);

impl Files {
    /// The host supplies the next pull so cancellation and scheduling stay with its runtime.
    pub async fn remote(
        self: &Arc<Self>,
        mut next: Option<Read>,
        mut pull: impl FnMut() -> Option<Read>,
    ) {
        while let Some(read) = next {
            let sent = now();
            let bytes = match self.0.span(&read) {
                Ok(span) => self.start(span).await,
                Err(e) => Err(e),
            };
            read.complete_timed(sent, now, bytes);
            next = pull();
        }
    }
    pub fn is_empty(&self) -> bool {
        self.0.locations.is_empty()
    }

    pub fn is_file_listing(&self) -> bool {
        matches!(self.3, Footers::Files(..))
    }

    pub fn len(&self) -> usize {
        self.0.locations.len()
    }
    pub fn io(&self) -> (u64, u64) {
        self.0.io()
    }

    pub fn bytes_total(&self) -> Option<u64> {
        (0..self.len()).try_fold(0u64, |n, i| n.checked_add(self.0.version(i)?.len()))
    }

    #[cfg(test)]
    pub async fn open(places: Vec<Location>) -> VortexResult<Arc<Self>> {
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

    pub fn new(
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

    pub fn pin_listing(
        &self,
        entries: impl IntoIterator<Item = Option<ObjectMeta>>,
    ) -> VortexResult<()> {
        for (i, meta) in entries.into_iter().enumerate() {
            if let Some(meta) = meta
                && matches!(self.0.locations.get(i), Some(Location::Object(..)))
            {
                let version = self.0.pin(i, Version::Store(meta))?;
                self.0.publish(i, version.revision());
            }
        }
        Ok(())
    }

    pub fn directory(places: Vec<Location>, args: &[String]) -> Directory {
        Directory::new(places, |location| match location {
            Location::Path(path) => object_name(path.as_os_str().as_encoded_bytes(), args),
            Location::Object(_, url) => object_name(url.to_string().as_bytes(), args),
        })
    }
    pub fn snapshot(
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

    pub fn footer(&self, i: usize, session: &VortexSession) -> Option<Cell<Arc<Plan>>> {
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

    pub fn are_local(&self) -> bool {
        self.0
            .locations
            .iter()
            .all(|entry| matches!(entry, Location::Path(_)))
    }

    pub fn read_local(&self, span: Span, reader: &mut LocalReader) -> VortexResult<ByteBuffer> {
        self.try_local(span, reader, true)?
            .ok_or_else(|| vortex_err!("local file declined a blocking read"))
    }

    pub fn try_local(
        &self,
        span: Span,
        reader: &mut LocalReader,
        wait: bool,
    ) -> VortexResult<Option<ByteBuffer>> {
        reader.read(&self.0, self, span, wait)
    }

    // Listings can carry subsecond modification times while GET sends an
    // HTTP date. A strong validator identifies the bytes across both APIs.
    fn pin_object(&self, i: usize, meta: ObjectMeta) -> VortexResult<&Version> {
        if let Some(old @ Version::Store(listed)) = self.0.version(i)
            && listed != &meta
            && listed.size == meta.size
            && listed.e_tag == meta.e_tag
            && (listed.version.is_none() || listed.version == meta.version)
            && !old.revision().is_empty()
        {
            return Ok(old);
        }
        self.0.pin(i, Version::Store(meta))
    }

    pub async fn pin_positions(self: &Arc<Self>) -> VortexResult<()> {
        futures::future::try_join_all(self.0.locations.iter().enumerate().map(
            |(i, loc)| async move {
                if let Location::Object(store, url) = loc {
                    let meta = store.head(url.prefix()).await.map_err(|e| url.error(e))?;
                    self.pin_object(i, meta)?;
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
    pub async fn read(self: &Arc<Self>, span: Span) -> VortexResult<ByteBuffer> {
        let files = Arc::clone(self);
        let call = async move { files.start(span).await };
        match self.0.locations[span.object as usize] {
            Location::Object(..) => on(&runtime()?, call).await,
            Location::Path(_) => self.drive(call).await,
        }
    }

    pub async fn start(self: &Arc<Self>, span: Span) -> VortexResult<ByteBuffer> {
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
                let meta = store.head(url.prefix()).await.map_err(|e| url.error(e))?;
                self.pin_object(i, meta)?;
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
            .map_err(|e| url.error(e))?;
        let observed = result.meta.clone();
        if result.range != range {
            vortex_bail!("{url}: {:?} came for {range:?}", result.range)
        }
        let bytes = self.store_bytes(url, result, alignment).await?;
        let version = self.pin_object(i, observed)?;
        if self.0.pinned[i].get().is_none() {
            self.0.publish(i, version.revision());
        }
        Ok(bytes)
    }

    /// Collect a streaming response directly into the aligned host allocation.
    async fn store_bytes(
        &self,
        url: &ObjectUrl,
        result: GetResult,
        alignment: Alignment,
    ) -> VortexResult<ByteBuffer> {
        let len = usize::try_from(result.range.end - result.range.start)?;
        let bytes = if self.6.ptr_eq(BufferAllocatorRef::static_ref()) {
            ByteBuffer::from(result.bytes().await.map_err(|e| url.error(e))?).aligned(alignment)
        } else {
            let mut body = result.into_stream();
            let mut out = ByteBufferMut::with_capacity_aligned_in(len, alignment, self.6.clone());
            while let Some(chunk) = body.try_next().await.map_err(|e| url.error(e))? {
                if chunk.len() > len - out.len() {
                    vortex_bail!("{url}: response exceeds {len} bytes")
                }
                out.extend_from_slice(&chunk);
            }
            out.freeze()
        };
        if bytes.len() != len {
            vortex_bail!("{url}: expected {len} bytes, got {}", bytes.len())
        }
        Ok(bytes)
    }

    // Whole metadata and footer suffixes both discover the revision
    // with the GET. Keep the body on the same runtime as the headers.
    async fn discover(
        self: &Arc<Self>,
        i: usize,
        suffix: bool,
    ) -> VortexResult<Option<(Span, ByteBuffer)>> {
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
            let started = now();
            let result = match store.get_opts(url.prefix(), options).await {
                Ok(result) => result,
                // Azure accepts bounded ranges only. Pin the length first
                // and let the normal footer lookup issue its bounded read.
                Err(object_store::Error::NotSupported { .. }) if suffix => {
                    let meta = store.head(url.prefix()).await.map_err(|e| url.error(e))?;
                    files.pin_object(i, meta)?;
                    return Ok(None);
                }
                Err(e) => return Err(url.error(e)),
            };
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
            files.pin_object(i, result.meta.clone())?;
            files.0.issue(span);
            let alignment = if suffix {
                files.alignment(location)
            } else {
                Alignment::none()
            };
            let bytes = files.store_bytes(url, result, alignment).await?;
            files.2.land(span.len.into(), started, now());
            Ok(Some((span, bytes)))
        })
        .await
    }

    pub async fn whole<T: Send + Sync + 'static>(
        self: &Arc<Self>,
        session: &VortexSession,
        bank: Arc<Memory>,
        cell: impl FnOnce(u64, LinkEstimate) -> VortexResult<Cell<T>>,
    ) -> VortexResult<Arc<T>> {
        let body = match &self.0.locations[0] {
            Location::Object(..) if self.0.version(0).is_some() => None,
            Location::Object(..) => self.discover(0, false).await?,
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

    pub fn loader<T: Send + Sync + 'static>(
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
            Arc::new(now),
            Arc::clone(&self.0.pinned),
        );
        (load, progress)
    }

    pub async fn bind_load<T: Send + Sync + 'static>(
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
    pub async fn drive<T: Send + 'static>(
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
    pub async fn load(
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
            self.discover(i, true).await?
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
    pub async fn validate(
        self: &Arc<Self>,
        slot: Option<Arc<dyn Fn(LocalReader) + Send + Sync>>,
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
                            slot(checked);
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

    /// Check bound local revisions on a blocking host thread.
    pub fn check_local(&self) -> VortexResult<()> {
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
