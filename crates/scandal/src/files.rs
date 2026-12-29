//! A bind and its executions share pins. Only readers own open files.
use once_cell::race::OnceBox;
use rustc_hash::FxHashMap;
use std::fmt::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail};

use crate::plan::{Object, Plan, Span};
use crate::scan::{Read, Scan};

/// Name a physical table for both cached objects and saved positions.
/// Paths cannot contain NUL. Lengths keep argument boundaries unambiguous.
pub fn object_name(path: &[u8], args: &[String]) -> Vec<u8> {
    let mut name = path.to_vec();
    for arg in args {
        name.push(0);
        name.extend_from_slice(&(arg.len() as u64).to_le_bytes());
        name.extend_from_slice(arg.as_bytes());
    }
    name
}

/// Both filesystem clocks must have passed the coarse timestamp tick.
/// The host supplies the observation time, including when checking saved rows.
pub fn local_revision(len: u64, modified: SystemTime, id: [u64; 4], now: SystemTime) -> Vec<u8> {
    let changed = u32::try_from(id[3])
        .ok()
        .and_then(|ns| UNIX_EPOCH.checked_add(Duration::new(id[2], ns)));
    let mature = |t| now.duration_since(t).is_ok_and(|age| age.as_secs() >= 1);
    if cfg!(unix) && mature(modified) && changed.is_some_and(mature) {
        format!("local:{len}:{modified:?}:{id:?}").into_bytes()
    } else {
        vec![]
    }
}

/// Preserve both storage validators in the cache key. A weak tag or wildcard
/// cannot identify a particular representation.
pub fn object_revision(len: u64, etag: Option<&str>, version: Option<&str>) -> Option<Vec<u8>> {
    let etag = etag.filter(|tag| {
        !tag.trim().is_empty() && tag.trim() != "*" && !tag.trim_start().starts_with("W/")
    });
    let version = version.filter(|version| !version.is_empty());
    (etag.is_some() || version.is_some())
        .then(|| format!("object:{:?}", (len, etag, version)).into_bytes())
}

pub type Pins = Arc<[std::sync::OnceLock<Arc<Object>>]>;

pub struct Files<L, V> {
    pub pinned: Pins,
    metadata: Option<Pins>,
    pub objects: Vec<Object>,
    pub locations: Vec<L>,
    bind: Arc<()>,
    versions: Vec<Arc<OnceBox<V>>>,
    reads: AtomicU64,
    bytes: AtomicU64,
}

impl<L, V: Eq> Files<L, V> {
    pub fn new(locations: Vec<L>, name: impl Fn(&L) -> Vec<u8>) -> Self {
        let objects: Vec<_> = locations
            .iter()
            .map(|l| Object {
                name: name(l),
                revision: vec![],
            })
            .collect();
        Self::with_objects(locations, objects)
    }

    fn with_objects(locations: Vec<L>, objects: Vec<Object>) -> Self {
        let mut pins = FxHashMap::default();
        let versions = objects
            .iter()
            .map(|o| {
                Arc::clone(
                    pins.entry(&o.name)
                        .or_insert_with(|| Arc::new(OnceBox::new())),
                )
            })
            .collect();
        Self {
            metadata: None,
            pinned: locations.iter().map(|_| Default::default()).collect(),
            objects,
            bind: Arc::new(()),
            versions,
            locations,
            reads: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
        }
    }

    /// Table object numbers are indices in the host directory.
    pub fn from_plan(
        plan: &Plan,
        parse: impl FnMut(String) -> VortexResult<L>,
    ) -> VortexResult<Self> {
        let locations = plan
            .table_paths()?
            .into_iter()
            .map(parse)
            .collect::<VortexResult<Vec<_>>>()?;
        let objects = plan.objects().iter().map(|(_, o)| o.clone()).collect();
        let files = Self::with_objects(locations, objects);
        for (slot, (_, object)) in files.pinned.iter().zip(plan.objects().iter()) {
            slot.get_or_init(|| Arc::new(object.clone()));
        }
        Ok(files)
    }
    /// A manifest can change physical row addresses even if it names the
    /// same objects. Its pins identify positions without becoming scan inputs.
    #[must_use]
    pub fn with_metadata(mut self, metadata: Option<&Self>) -> Self {
        self.metadata = metadata.map(|m| Arc::clone(&m.pinned));
        self
    }

    pub fn publish_immutable(&self) {
        for i in 0..self.locations.len() {
            self.publish(i, b"immutable".to_vec());
        }
    }

    /// Publish only after opening the handle. Until then the zero-length
    /// discovery request uses the bind-local name.
    pub fn publish(&self, i: usize, revision: Vec<u8>) {
        self.pinned[i].get_or_init(|| {
            Arc::new(Object {
                name: self.objects[i].name.clone(),
                revision,
            })
        });
    }

    /// A persistent position table needs the ordered directory, not just
    /// its first file. Empty validators only identify a single live binding.
    pub fn position_revision(&self, revision: impl Fn(&V) -> Vec<u8>) -> VortexResult<String> {
        let mut key = String::new();
        let mut append = |object: &Object, version: &[u8]| -> VortexResult<()> {
            if version.is_empty() {
                vortex_bail!(
                    "object {} has no stable position revision",
                    String::from_utf8_lossy(&object.name)
                )
            }
            for part in [object.name.as_slice(), version] {
                for byte in part {
                    write!(key, "{byte:02x}").expect("writing into a String");
                }
                key.push('.');
            }
            Ok(())
        };
        for (i, object) in self.objects.iter().enumerate() {
            append(object, &self.version(i).map(&revision).unwrap_or_default())?;
        }
        if let Some(pins) = &self.metadata {
            for pin in pins.iter() {
                let Some(object) = pin.get() else {
                    vortex_bail!("no metadata revision")
                };
                append(object, &object.revision)?;
            }
        }
        if key.is_empty() {
            key.push_str("empty");
        }
        Ok(key)
    }

    pub fn span(&self, read: &Read) -> VortexResult<Span> {
        let span = read.span();
        if let Some(object) = read.object()
            && self
                .pinned
                .get(span.object as usize)
                .and_then(|p| p.get())
                .map(AsRef::as_ref)
                != Some(object)
        {
            vortex_bail!("unopened revision of {:?}", object.name);
        }
        Ok(span)
    }

    pub fn version(&self, index: usize) -> Option<&V> {
        self.versions.get(index)?.get()
    }

    // Never run host code inside the publication. Concurrent openers
    // compare their own observation with the one that won.
    pub fn pin(&self, index: usize, observed: V) -> VortexResult<&V> {
        let slot = &self.versions[index];
        let observed = if slot.get().is_some() {
            observed
        } else {
            match slot.set(Box::new(observed)) {
                Ok(()) => return Ok(slot.get().unwrap()),
                Err(other) => *other,
            }
        };
        let version = slot.get().unwrap();
        if *version != observed {
            vortex_bail!(
                "file changed since bind: {}",
                String::from_utf8_lossy(&self.objects[index].name)
            )
        }
        Ok(version)
    }

    pub fn issue(&self, span: Span) {
        self.reads.fetch_add(1, Relaxed);
        self.bytes.fetch_add(span.len.into(), Relaxed);
    }

    pub fn io(&self) -> (u64, u64) {
        (self.reads.load(Relaxed), self.bytes.load(Relaxed))
    }
}

/// Host operations on a checked handle. A nonblocking read may decline,
/// leaving its prefix on the handle for the same range on a blocking thread.
pub trait FileOps: Sized {
    type Location;
    type Version: Eq;
    type Context;
    fn open(
        context: &Self::Context,
        location: &Self::Location,
    ) -> VortexResult<(Self, Self::Version)>;
    fn read(
        &mut self,
        context: &Self::Context,
        span: Span,
        wait: bool,
    ) -> VortexResult<Option<ByteBuffer>>;
    fn version(&self, location: &Self::Location) -> VortexResult<Self::Version>;
    fn lend(&self) -> Option<Self> {
        None
    }
}

pub struct Reader<H>(Option<(Arc<()>, u32, H)>);

impl<H> Default for Reader<H> {
    fn default() -> Self {
        Self(None)
    }
}

impl<H: FileOps> Reader<H> {
    /// Try the scan's next read without opening a file. A miss leaves the
    /// normal reader responsible for pulling before the host sleeps.
    pub fn try_pull(&self, scan: &Scan, now: u64) -> Option<Read> {
        scan.pull(now, Some(self.0.as_ref()?.1))
    }

    pub fn lend(&self) -> Option<Self> {
        let (bind, id, handle) = self.0.as_ref()?;
        Some(Self(Some((bind.clone(), *id, handle.lend()?))))
    }

    pub fn read(
        &mut self,
        files: &Files<H::Location, H::Version>,
        context: &H::Context,
        span: Span,
        wait: bool,
    ) -> VortexResult<Option<ByteBuffer>> {
        let i = span.object as usize;
        let prior = self.0.take();
        let Some(location) = files.locations.get(i) else {
            vortex_bail!("unknown file {i}")
        };
        // Only a successful read or a nonblocking miss can retain the handle.
        let mut active = match prior
            .filter(|(bind, id, _)| *id == span.object && Arc::ptr_eq(bind, &files.bind))
        {
            Some(active) => active,
            None if !wait => return Ok(None),
            None => {
                let (handle, observed) = H::open(context, location)?;
                files.pin(i, observed)?;
                let active = (files.bind.clone(), span.object, handle);
                if span.len == 0 {
                    self.0 = Some(active);
                    return Ok(Some(ByteBuffer::empty()));
                }
                active
            }
        };
        let result = if span.len == 0 {
            Ok(wait.then(ByteBuffer::empty))
        } else {
            active.2.read(context, span, wait)
        };
        if !matches!(result, Ok(None)) {
            if span.len != 0 {
                files.issue(span);
            }
            files.pin(i, active.2.version(location)?)?;
        }
        let bytes = result?;
        self.0 = Some(active);
        Ok(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn argument_boundaries_distinguish_table_objects() {
        assert_ne!(
            object_name(b"a.db", &["a".into(), "bc".into()]),
            object_name(b"a.db", &["ab".into(), "c".into()])
        );
    }

    #[test]
    fn repeated_locations_keep_distinct_rows_but_share_the_bind_version() {
        let files = Files::new(vec!["a", "b", "a"], |p| p.as_bytes().to_vec());
        files.pin(0, 1).unwrap();
        files.pin(1, 2).unwrap();
        files.publish(0, vec![]);
        files.publish(2, vec![]);
        let names = crate::scan::Sources::Pinned(files.pinned.clone());
        assert_ne!(names.source(0), names.source(2));
        assert!(files.pin(2, 2).is_err());
    }

    struct Handle(Arc<AtomicU64>);

    impl FileOps for Handle {
        type Location = u8;
        type Version = ();
        type Context = Arc<AtomicU64>;

        fn open(opens: &Self::Context, _: &u8) -> VortexResult<(Self, ())> {
            assert_eq!(Arc::strong_count(opens), 1, "previous handle still open");
            opens.fetch_add(1, Relaxed);
            Ok((Self(opens.clone()), ()))
        }

        fn read(
            &mut self,
            _: &Self::Context,
            span: Span,
            _: bool,
        ) -> VortexResult<Option<ByteBuffer>> {
            if span.offset != 0 {
                vortex_bail!("read failed")
            }
            Ok(Some(vec![self.0.load(Relaxed) as u8].into()))
        }

        fn version(&self, _: &u8) -> VortexResult<()> {
            Ok(())
        }
    }

    #[test]
    fn a_reader_reuses_only_consecutive_successes() {
        let files = Files::new(vec![0, 1], |id| vec![*id]);
        let opens = Arc::new(AtomicU64::new(0));
        let mut reader = Reader::<Handle>::default();
        let mut read = |object, offset| {
            reader.read(
                &files,
                &opens,
                Span {
                    object,
                    offset,
                    len: 1,
                },
                true,
            )
        };
        for (i, n) in [(0, 1), (0, 1), (1, 2)] {
            assert_eq!(read(i, 0).unwrap().unwrap().as_slice(), [n]);
        }
        assert!(read(1, 1).is_err());
        assert_eq!(Arc::strong_count(&opens), 1);
    }
}
