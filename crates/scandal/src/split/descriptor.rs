//! Serializable `SplitDescriptor` and coordinator-side `PrefetchedMetaStore` (`DESIGN.md` §1).
//!
//! Enables distributed coordinators (Spark / Trino / Ray) to capture footer/tail bytes fetched
//! during `Splitter` metadata expansion and ship them inside each `SplitDescriptor` so remote
//! workers open Vortex and Parquet splits with **0 redundant metadata GETs**.

use std::ops::Range;
use std::sync::Arc;

use bytes::{BufMut, Bytes, BytesMut};
use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use crate::io::{
    ByteRead, IoIntent, IoScheduler, IoScope, ObjectId, PhysicalRead, Priority, ReadResult,
    ReadTarget,
};

const WIRE_MAGIC: &[u8; 8] = b"SCSPLIT1";
const WIRE_BATCH_MAGIC: &[u8; 8] = b"SCSPLTB1";

/// Wire-serializable per-source split descriptor (`DESIGN.md` §1).
///
/// Carries the logical `source_id` (`ObjectIdentity::location`), the source-local `row_range`,
/// and optional `prefetched_meta` footer/tail bytes captured during coordinator split planning.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SplitDescriptor {
    /// Storage object URI / identifier (`ObjectIdentity::location`).
    pub source_id: Arc<str>,
    /// Source-local ordinal row range `[start..end)` assigned to this split.
    pub row_range: Range<u64>,
    /// Optional pre-fetched footer / tail metadata bytes (`[object_len - meta.len() .. object_len)`).
    pub prefetched_meta: Option<Bytes>,
}

impl SplitDescriptor {
    /// Constructs a new `SplitDescriptor`.
    #[must_use]
    pub fn new(
        source_id: impl Into<Arc<str>>,
        row_range: Range<u64>,
        prefetched_meta: Option<Bytes>,
    ) -> Self {
        Self {
            source_id: source_id.into(),
            row_range,
            prefetched_meta,
        }
    }

    /// Serializes this `SplitDescriptor` into a self-contained binary wire frame (`Bytes`).
    #[must_use]
    pub fn to_bytes(&self) -> Bytes {
        let src_bytes = self.source_id.as_bytes();
        let meta_len = self.prefetched_meta.as_ref().map_or(0, Bytes::len);
        let cap = 8 + 4 + src_bytes.len() + 16 + 1 + if meta_len > 0 { 4 + meta_len } else { 0 };
        let mut out = BytesMut::with_capacity(cap);
        self.encode_into(&mut out);
        out.freeze()
    }

    /// Deserializes a `SplitDescriptor` from `wire`, slicing `prefetched_meta` **zero-copy** out of `wire`.
    pub fn from_bytes(wire: Bytes) -> VortexResult<Self> {
        let mut cursor = 0usize;
        if wire.len() < 8 || &wire[..8] != WIRE_MAGIC {
            vortex_bail!("invalid SplitDescriptor magic header");
        }
        cursor += 8;
        let desc = Self::decode_at(&wire, &mut cursor)?;
        if cursor != wire.len() {
            vortex_bail!(
                "trailing bytes after SplitDescriptor: consumed {cursor} of {}",
                wire.len()
            );
        }
        Ok(desc)
    }

    /// Serializes a slice of `SplitDescriptor`s into a single binary batch frame.
    #[must_use]
    pub fn encode_batch(descriptors: &[Self]) -> Bytes {
        let mut out = BytesMut::with_capacity(12 + descriptors.len() * 48);
        out.put_slice(WIRE_BATCH_MAGIC);
        out.put_u32_le(u32::try_from(descriptors.len()).unwrap_or(u32::MAX));
        for d in descriptors {
            d.encode_into(&mut out);
        }
        out.freeze()
    }

    /// Deserializes a batch of `SplitDescriptor`s from `wire` with zero-copy `prefetched_meta` slicing.
    pub fn decode_batch(wire: Bytes) -> VortexResult<Vec<Self>> {
        if wire.len() < 12 || &wire[..8] != WIRE_BATCH_MAGIC {
            vortex_bail!("invalid SplitDescriptor batch magic header");
        }
        let count = u32::from_le_bytes([wire[8], wire[9], wire[10], wire[11]]) as usize;
        let mut cursor = 12usize;
        let mut out = Vec::with_capacity(count.min(1024));
        for _ in 0..count {
            if wire.len().saturating_sub(cursor) < 8 || &wire[cursor..cursor + 8] != WIRE_MAGIC {
                vortex_bail!("corrupted SplitDescriptor entry inside batch at offset {cursor}");
            }
            cursor += 8;
            out.push(Self::decode_at(&wire, &mut cursor)?);
        }
        if cursor != wire.len() {
            vortex_bail!(
                "trailing bytes after SplitDescriptor batch: consumed {cursor} of {}",
                wire.len()
            );
        }
        Ok(out)
    }

    /// Satisfies a remote worker's metadata [`ByteRead`] (`Suffix` or tail `Range` within
    /// `[object_len - meta.len() .. object_len)`) directly from `self.prefetched_meta` in
    /// **0 storage GETs**, returning `None` if `read` accesses data bytes outside the prefetched tail.
    #[must_use]
    pub fn satisfy_tail_read(&self, object_len: u64, read: &ByteRead) -> Option<ReadResult> {
        let meta = self.prefetched_meta.as_ref()?;
        let meta_len = u64::try_from(meta.len()).ok()?;
        if meta_len == 0 || meta_len > object_len {
            return None;
        }
        let tail_start = object_len - meta_len;

        let (req_start, req_end, align) = match *read {
            ByteRead::Range {
                offset,
                len,
                alignment,
            } => {
                let end = offset.checked_add(u64::from(len))?;
                if offset < tail_start || end > object_len {
                    return None;
                }
                (offset, end, alignment)
            }
            ByteRead::Suffix { len } => {
                let actual = u64::from(len).min(object_len);
                let start = object_len - actual;
                if start < tail_start {
                    return None;
                }
                (start, object_len, read.alignment())
            }
        };

        let rel_start = usize::try_from(req_start - tail_start).ok()?;
        let rel_end = usize::try_from(req_end - tail_start).ok()?;
        let sliced = meta.slice(rel_start..rel_end);
        let aligned = ByteBuffer::from(sliced).aligned(align);
        Some(ReadResult::new(
            BufferHandle::new_host(aligned),
            Some(object_len),
        ))
    }

    /// Pre-seeds the prefetched tail slice into a remote worker's [`IoScheduler`] (`EntryState::Held`
    /// retained by `scope`) so exact tail reads resolve synchronously inside `IoScheduler::flush`
    /// without emitting any [`PhysicalRead`].
    pub fn seed_tail_in_scheduler(
        &self,
        scheduler: &Arc<IoScheduler>,
        object_id: ObjectId,
        object_len: u64,
        scope: &IoScope,
    ) -> bool {
        let Some(meta) = self.prefetched_meta.as_ref() else {
            return false;
        };
        let Ok(meta_len_u64) = u64::try_from(meta.len()) else {
            return false;
        };
        if meta_len_u64 == 0 || meta_len_u64 > object_len {
            return false;
        }
        let Ok(len_u32) = u32::try_from(meta_len_u64) else {
            return false;
        };
        let offset = object_len - meta_len_u64;
        let target = ReadTarget::new(object_id, ByteRead::range(offset, len_u32));

        let mut sess = scheduler.session(scope);
        let _ = sess.submit(target, IoIntent::Announce);
        let _ = sess.submit(target, IoIntent::Fetch(Priority::Pioneer));
        scheduler.flush(&mut sess, Some(scope));

        let mut pending = Vec::with_capacity(2);
        scheduler.take_reads(usize::MAX, &mut pending);
        let mut seeded = false;
        for pr in pending {
            if pr.object == object_id
                && let Some(res) = self.satisfy_tail_read(object_len, &pr.read)
            {
                scheduler.complete(pr.id, Ok(res));
                seeded = true;
            }
        }
        let mut completions = Vec::new();
        let _ = sess.poll_completions(&mut completions);
        seeded
    }

    fn encode_into(&self, out: &mut BytesMut) {
        let src_bytes = self.source_id.as_bytes();
        out.put_slice(WIRE_MAGIC);
        out.put_u32_le(u32::try_from(src_bytes.len()).unwrap_or(u32::MAX));
        out.put_slice(src_bytes);
        out.put_u64_le(self.row_range.start);
        out.put_u64_le(self.row_range.end);
        match &self.prefetched_meta {
            Some(meta) => {
                out.put_u8(1);
                out.put_u32_le(u32::try_from(meta.len()).unwrap_or(u32::MAX));
                out.put_slice(meta);
            }
            None => {
                out.put_u8(0);
            }
        }
    }

    fn decode_at(wire: &Bytes, cursor: &mut usize) -> VortexResult<Self> {
        let read_u32 = |cur: &mut usize| -> VortexResult<u32> {
            if wire.len().saturating_sub(*cur) < 4 {
                vortex_bail!("unexpected EOF reading u32 in SplitDescriptor");
            }
            let v =
                u32::from_le_bytes([wire[*cur], wire[*cur + 1], wire[*cur + 2], wire[*cur + 3]]);
            *cur += 4;
            Ok(v)
        };
        let read_u64 = |cur: &mut usize| -> VortexResult<u64> {
            if wire.len().saturating_sub(*cur) < 8 {
                vortex_bail!("unexpected EOF reading u64 in SplitDescriptor");
            }
            let mut arr = [0u8; 8];
            arr.copy_from_slice(&wire[*cur..*cur + 8]);
            *cur += 8;
            Ok(u64::from_le_bytes(arr))
        };

        let src_len = read_u32(cursor)? as usize;
        if wire.len().saturating_sub(*cursor) < src_len {
            vortex_bail!("unexpected EOF reading source_id in SplitDescriptor");
        }
        let src_str = std::str::from_utf8(&wire[*cursor..*cursor + src_len])
            .map_err(|e| vortex_err!("invalid UTF-8 source_id in SplitDescriptor: {e}"))?;
        let source_id: Arc<str> = Arc::from(src_str);
        *cursor += src_len;

        let start = read_u64(cursor)?;
        let end = read_u64(cursor)?;
        if end < start {
            vortex_bail!("invalid SplitDescriptor row_range {start}..{end}");
        }

        if wire.len().saturating_sub(*cursor) < 1 {
            vortex_bail!("unexpected EOF reading prefetched_meta tag in SplitDescriptor");
        }
        let tag = wire[*cursor];
        *cursor += 1;
        let prefetched_meta = match tag {
            0 => None,
            1 => {
                let meta_len = read_u32(cursor)? as usize;
                if wire.len().saturating_sub(*cursor) < meta_len {
                    vortex_bail!(
                        "unexpected EOF reading prefetched_meta payload in SplitDescriptor"
                    );
                }
                let sliced = wire.slice(*cursor..*cursor + meta_len);
                *cursor += meta_len;
                Some(sliced)
            }
            other => vortex_bail!("unknown prefetched_meta tag {other} in SplitDescriptor"),
        };

        Ok(Self {
            source_id,
            row_range: start..end,
            prefetched_meta,
        })
    }
}

/// Captured tail metadata entry for a single `source_id`.
#[derive(Clone, Debug)]
pub struct PrefetchedMetaEntry {
    pub tail_bytes: Bytes,
    pub object_len: Option<u64>,
}

/// Thread-safe coordinator store recording pre-fetched footer/tail slices during `Splitter` expansion.
#[derive(Debug, Default)]
pub struct PrefetchedMetaStore {
    entries: RwLock<FxHashMap<Arc<str>, PrefetchedMetaEntry>>,
}

impl PrefetchedMetaStore {
    /// Creates an empty `PrefetchedMetaStore`.
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Explicitly records pre-fetched footer/tail `Bytes` for `source_id`.
    pub fn insert(
        &self,
        source_id: impl Into<Arc<str>>,
        tail_bytes: Bytes,
        object_len: Option<u64>,
    ) {
        let key = source_id.into();
        let mut guard = self.entries.write();
        match guard.get_mut(&key) {
            Some(existing) if existing.tail_bytes.len() >= tail_bytes.len() => {}
            Some(existing) => {
                existing.tail_bytes = tail_bytes;
                if object_len.is_some() {
                    existing.object_len = object_len;
                }
            }
            None => {
                guard.insert(
                    key,
                    PrefetchedMetaEntry {
                        tail_bytes,
                        object_len,
                    },
                );
            }
        }
    }

    /// Inspects a completed [`PhysicalRead`] + [`ReadResult`] from the coordinator's I/O pump and
    /// automatically records any tail-anchored read (`Suffix` or `Range` ending at `object_len`).
    pub fn record_physical_read(&self, read: &PhysicalRead, result: &ReadResult) {
        let Some(host) = result.bytes.as_host_opt() else {
            return;
        };
        let is_tail = match (read.read, result.object_len) {
            (ByteRead::Suffix { .. }, _) => true,
            (ByteRead::Range { offset, len, .. }, Some(total)) => {
                offset.saturating_add(u64::from(len)) == total
            }
            _ => false,
        };
        if !is_tail {
            return;
        }
        let bytes = Bytes::copy_from_slice(host.as_slice());
        self.insert(
            Arc::clone(&read.identity.location),
            bytes,
            result.object_len,
        );
    }

    /// Returns the captured tail `Bytes` for `source_id`, if present.
    #[must_use]
    pub fn get_bytes(&self, source_id: &str) -> Option<Bytes> {
        self.entries
            .read()
            .get(source_id)
            .map(|e| e.tail_bytes.clone())
    }

    /// Returns the full `PrefetchedMetaEntry` for `source_id`, if present.
    #[must_use]
    pub fn get(&self, source_id: &str) -> Option<PrefetchedMetaEntry> {
        self.entries.read().get(source_id).cloned()
    }

    /// Returns the number of sources with captured metadata.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.read().len()
    }

    /// Returns `true` if no metadata entries have been recorded.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.read().is_empty()
    }
}
