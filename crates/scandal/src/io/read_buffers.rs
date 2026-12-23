use crate::io::read_batch::PlacedBuffer;
use crate::io::{ByteRead, IoRequest, ObjectId, ReadTarget};
use smallvec::SmallVec;
use std::ops::Range;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::ByteBuffer;

const READ_BUFFERS_SORT_THRESHOLD: usize = 16;

#[inline]
const fn read_target_key(target: &ReadTarget) -> (u32, u8, u64, u32) {
    match target.read {
        ByteRead::Range {
            byte_offset: offset,
            len_bytes: len,
            ..
        } => (target.object.0, 0, offset, len),
        ByteRead::Suffix { len_bytes: len } => (target.object.0, 1, 0, len),
    }
}

#[inline]
const fn range_offset_key(target: &ReadTarget) -> (u32, bool, u64) {
    match target.read {
        ByteRead::Range {
            byte_offset: offset,
            ..
        } => (target.object.0, false, offset),
        ByteRead::Suffix { .. } => (target.object.0, true, 0),
    }
}

/// Pure binary-search + `max_len`-bounded backward scan over entries sorted by
/// `(object_id, is_suffix, byte_offset)`.
///
/// Visits only `Range` entries for `object_id` with `offset` in
/// `[range.end.saturating_sub(max_len)..=range.start]` in descending offset order and returns the
/// first match accepted by `accept`.
fn find_covering_sorted<'a, T, R>(
    entries: &'a [T],
    object_id: u32,
    range: Range<u64>,
    max_len: u64,
    range_key: impl Fn(&T) -> (u32, bool, u64),
    mut accept: impl FnMut(&'a T) -> Option<R>,
) -> Option<R> {
    let req_len = range.end.checked_sub(range.start)?;
    if req_len > max_len {
        return None;
    }
    let min_offset = range.end.saturating_sub(max_len);
    let hi = entries.partition_point(|entry| range_key(entry) <= (object_id, false, range.start));
    for entry in entries[..hi].iter().rev() {
        let (obj, is_suffix, offset) = range_key(entry);
        if obj != object_id || is_suffix || offset < min_offset {
            break;
        }
        if let Some(found) = accept(entry) {
            return Some(found);
        }
    }
    None
}

#[inline]
const fn placement_key(placement: crate::io::MemoryPlacement) -> (u8, u32) {
    match placement {
        crate::io::MemoryPlacement::Host => (0, 0),
        crate::io::MemoryPlacement::Device(dev) => (1, dev.0),
    }
}

#[inline]
const fn placed_target_key(
    target: &ReadTarget,
    placement: crate::io::MemoryPlacement,
) -> ((u32, u8, u64, u32), (u8, u32)) {
    (read_target_key(target), placement_key(placement))
}

/// Plan-facing read buffers passed to `LeafNode::decode` and `LeafNode::probe_sorted`.
///
/// Uses an L1-friendly linear scan for small batches (`<= 16` buffers) and sorts in-place for
/// $O(\log C)$ binary-search lookup on wide tables (e.g. `1,000–5,000` columns).
#[derive(Clone, Debug, Default)]
pub struct ReadBuffers {
    entries: Vec<PlacedBuffer>,
    /// Per-object maximum byte length (`max(declared_len, host_buf_len)`) across buffered host
    /// `ByteRead::Range` entries, sorted by `ObjectId`. Bounds backward scans in sorted subrange
    /// lookups to $O(\log n + k)$ instead of $O(n)$.
    max_host_range_len: SmallVec<[(ObjectId, u64); 2]>,
    sorted: bool,
}

impl ReadBuffers {
    /// Creates an empty `ReadBuffers` handle.
    #[must_use]
    pub fn empty() -> Self {
        Self {
            entries: Vec::new(),
            max_host_range_len: SmallVec::new(),
            sorted: false,
        }
    }

    /// Creates `ReadBuffers` from `(ReadTarget, BufferHandle)` entries (defaulting placement to `Host`).
    #[must_use]
    pub fn from_entries(entries: Vec<(ReadTarget, BufferHandle)>) -> Self {
        let placed = entries
            .into_iter()
            .map(|(t, b)| ((t, crate::io::MemoryPlacement::Host), b))
            .collect();
        Self::from_placed_entries(placed)
    }

    /// Creates `ReadBuffers` from `((ReadTarget, MemoryPlacement), BufferHandle)` entries.
    #[must_use]
    pub fn from_placed_entries(
        mut entries: Vec<((ReadTarget, crate::io::MemoryPlacement), BufferHandle)>,
    ) -> Self {
        let sorted = entries.len() > READ_BUFFERS_SORT_THRESHOLD;
        if sorted {
            entries.sort_unstable_by_key(|((t, p), _)| placed_target_key(t, *p));
            entries.dedup_by(Self::merge_duplicate);
        } else if entries.len() > 1 {
            // Preserve insertion order and avoid allocating an index for small batches.
            let mut unique = 1;
            for i in 1..entries.len() {
                let (prefix, rest) = entries.split_at_mut(i);
                if !prefix[..unique]
                    .iter_mut()
                    .any(|kept| Self::merge_duplicate(&mut rest[0], kept))
                {
                    if unique != i {
                        entries.swap(unique, i);
                    }
                    unique += 1;
                }
            }
            entries.truncate(unique);
        }
        let mut this = Self {
            entries,
            max_host_range_len: SmallVec::new(),
            sorted,
        };
        for i in 0..this.entries.len() {
            let entry = &this.entries[i];
            if entry.0.1.is_host()
                && let ByteRead::Range { len_bytes, .. } = entry.0.0.read
            {
                let obj = entry.0.0.object;
                let max_len = u64::from(len_bytes).max(entry.1.len() as u64);
                this.record_host_range_len(obj, max_len);
            }
        }
        this
    }

    fn record_host_range_len(&mut self, object: ObjectId, len: u64) {
        if self.max_host_range_len.len() <= 4 {
            for (idx, (id, max_len)) in self.max_host_range_len.iter_mut().enumerate() {
                if *id == object {
                    *max_len = (*max_len).max(len);
                    return;
                }
                if id.0 > object.0 {
                    self.max_host_range_len.insert(idx, (object, len));
                    return;
                }
            }
            self.max_host_range_len.push((object, len));
            return;
        }
        match self
            .max_host_range_len
            .binary_search_by_key(&object.0, |(id, _)| id.0)
        {
            Ok(idx) => {
                let slot = &mut self.max_host_range_len[idx].1;
                *slot = (*slot).max(len);
            }
            Err(idx) => self.max_host_range_len.insert(idx, (object, len)),
        }
    }

    #[inline]
    fn max_host_range_len(&self, object: ObjectId) -> Option<u64> {
        if self.max_host_range_len.len() <= 4 {
            return self
                .max_host_range_len
                .iter()
                .find(|(id, _)| *id == object)
                .map(|&(_, len)| len);
        }
        self.max_host_range_len
            .binary_search_by_key(&object.0, |(id, _)| id.0)
            .ok()
            .map(|idx| self.max_host_range_len[idx].1)
    }

    // ByteRead equality ignores alignment. A completed read can upgrade a
    // carried buffer, so keep its target and handle together in either order.
    fn merge_duplicate(candidate: &mut PlacedBuffer, kept: &mut PlacedBuffer) -> bool {
        let ((target, placement), incoming) = candidate;
        let ((existing, location), current) = kept;
        if target != existing || placement != location {
            return false;
        }
        if (incoming.alignment(), target.read.alignment())
            > (current.alignment(), existing.read.alignment())
        {
            std::mem::swap(candidate, kept);
        }
        true
    }

    /// Consumes `ReadBuffers` into `(ReadTarget, BufferHandle)` entries.
    #[must_use]
    pub fn into_entries(self) -> Vec<(ReadTarget, BufferHandle)> {
        self.entries.into_iter().map(|((t, _), b)| (t, b)).collect()
    }

    /// Total byte length across all buffered entries.
    #[must_use]
    pub fn total_bytes(&self) -> usize {
        self.entries
            .iter()
            .map(|((t, _), _)| t.read.len())
            .fold(0usize, usize::saturating_add)
    }

    /// Consumes `ReadBuffers` into `((ReadTarget, MemoryPlacement), BufferHandle)` entries.
    #[must_use]
    pub fn into_placed_entries(
        self,
    ) -> Vec<((ReadTarget, crate::io::MemoryPlacement), BufferHandle)> {
        self.entries
    }

    /// Merges two [`ReadBuffers`] sets into one, deduplicating by `(ReadTarget, MemoryPlacement)`
    /// so `total_bytes()` never double-counts overlapping entries.
    #[must_use]
    pub fn merged(self, other: Self) -> Self {
        let mut entries = self.entries;
        entries.extend(other.entries);
        Self::from_placed_entries(entries)
    }

    /// Looks up a buffer by `ReadTarget` (matching regardless of `Host` vs `Device` placement when
    /// unique, or preferring `Host` if both exist; use [`Self::get_placed`] for placement-exact lookup).
    #[must_use]
    pub fn get(&self, target: &ReadTarget) -> Option<&BufferHandle> {
        if self.sorted {
            let want = read_target_key(target);
            // Because `Host` sorts before `Device(_)` for the same `ReadTarget`, the first entry
            // with `read_target_key >= want` is `Host` if present, else the first `Device` match.
            let pos = self
                .entries
                .partition_point(|((t, _), _)| read_target_key(t) < want);
            return self
                .entries
                .get(pos)
                .filter(|((t, _), _)| read_target_key(t) == want)
                .map(|(_, b)| b);
        }
        self.entries
            .iter()
            .find(|((t, p), _)| t == target && p.is_host())
            .or_else(|| self.entries.iter().find(|((t, _), _)| t == target))
            .map(|(_, b)| b)
    }

    /// Looks up a buffer by exact `(ReadTarget, MemoryPlacement)`.
    #[must_use]
    pub fn get_placed(
        &self,
        target: &ReadTarget,
        placement: crate::io::MemoryPlacement,
    ) -> Option<&BufferHandle> {
        self.placed_index(target, placement)
            .map(|idx| &self.entries[idx].1)
    }

    fn placed_index(
        &self,
        target: &ReadTarget,
        placement: crate::io::MemoryPlacement,
    ) -> Option<usize> {
        if self.sorted {
            let want = placed_target_key(target, placement);
            return self
                .entries
                .binary_search_by_key(&want, |((t, p), _)| placed_target_key(t, *p))
                .ok();
        }
        self.entries
            .iter()
            .position(|((t, p), _)| t == target && *p == placement)
    }

    /// Looks up an exact target and placement with sufficient declared alignment.
    #[must_use]
    pub fn get_request(&self, req: &crate::io::IoRequest) -> Option<&BufferHandle> {
        self.get_placed(&req.target, req.placement())
            .filter(|buf| buf.is_aligned_to(req.alignment()))
    }

    /// An exact match or an aligned slice of an enclosing host range can supply this request.
    #[must_use]
    pub fn satisfies_request(&self, req: &IoRequest) -> bool {
        self.get_request(req).is_some() || self.host_subrange(req).is_some()
    }

    // Borrow the slice so availability checks need not clone the backing.
    fn host_subrange<'a>(&'a self, req: &IoRequest) -> Option<(&'a ByteBuffer, &'a [u8])> {
        let ByteRead::Range {
            byte_offset,
            len_bytes,
            alignment,
        } = req.target.read
        else {
            return None;
        };
        if !req.placement().is_host() {
            return None;
        }
        let end = byte_offset.checked_add(u64::from(len_bytes))?;
        let max_len = self.max_host_range_len(req.target.object)?;
        if u64::from(len_bytes) > max_len {
            return None;
        }
        let check =
            |((target, placement), buf): &'a PlacedBuffer| -> Option<(&'a ByteBuffer, &'a [u8])> {
                if target.object != req.target.object || !placement.is_host() {
                    return None;
                }
                let ByteRead::Range {
                    byte_offset: base,
                    len_bytes: len,
                    ..
                } = target.read
                else {
                    return None;
                };
                if end > base.checked_add(u64::from(len))? || !buf.is_aligned_to(alignment) {
                    return None;
                }
                let start = usize::try_from(byte_offset.checked_sub(base)?).ok()?;
                if !start.is_multiple_of(usize::from(alignment)) {
                    return None;
                }
                let host = buf.as_host_opt()?;
                let stop = usize::try_from(end - base).ok()?;
                Some((host, host.as_slice().get(start..stop)?))
            };
        if self.sorted {
            return find_covering_sorted(
                &self.entries,
                req.target.object.0,
                byte_offset..end,
                max_len,
                |((t, _), _)| range_offset_key(t),
                check,
            );
        }
        self.entries.iter().find_map(check)
    }

    /// Ensure an exact entry for `req`, slicing an enclosing host buffer zero-copy if needed.
    /// Returns `false` if the request cannot be supplied.
    pub fn ensure_subrange_entry(&mut self, req: &IoRequest) -> bool {
        let exact = self.placed_index(&req.target, req.placement());
        if exact.is_some_and(|i| self.entries[i].1.is_aligned_to(req.alignment())) {
            return true;
        }
        let Some((host, bytes)) = self.host_subrange(req) else {
            return false;
        };
        let slice = host.slice_ref_with_alignment(bytes, req.alignment());
        let entry = ((req.target, req.placement()), BufferHandle::new_host(slice));
        if entry.0.1.is_host()
            && let ByteRead::Range { len_bytes, .. } = entry.0.0.read
        {
            self.record_host_range_len(
                entry.0.0.object,
                u64::from(len_bytes).max(entry.1.len() as u64),
            );
        }
        if let Some(i) = exact {
            // Alignment is not part of the sort key. Upgrade a weak match in place.
            self.entries[i] = entry;
        } else if self.sorted {
            let key = placed_target_key(&entry.0.0, entry.0.1);
            let pos = self
                .entries
                .partition_point(|((t, p), _)| placed_target_key(t, *p) < key);
            self.entries.insert(pos, entry);
        } else {
            self.entries.push(entry);
            if self.entries.len() > READ_BUFFERS_SORT_THRESHOLD {
                self.entries
                    .sort_unstable_by_key(|((t, p), _)| placed_target_key(t, *p));
                self.sorted = true;
            }
        }
        true
    }

    /// Returns the buffer at `idx`.
    #[must_use]
    pub fn get_index(&self, idx: usize) -> Option<&BufferHandle> {
        self.entries.get(idx).map(|(_, b)| b)
    }

    /// Returns the number of buffers.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns `true` if there are no buffers.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Zero-copy slices `range` from any buffered host `ByteRead::Range` entry covering it on `object_id`.
    #[must_use]
    pub fn slice_range(
        &self,
        object_id: crate::io::ObjectId,
        range: Range<u64>,
    ) -> Option<bytes::Bytes> {
        if range.start > range.end {
            return None;
        }
        if range.is_empty() {
            return Some(bytes::Bytes::new());
        }
        let len = range.end - range.start;
        if let Ok(len_u32) = u32::try_from(len) {
            let exact =
                ReadTarget::new(object_id, crate::io::ByteRead::range(range.start, len_u32));
            if let Some(host) = self.get(&exact).and_then(BufferHandle::as_host_opt) {
                let needed = len as usize;
                if host.len() >= needed {
                    return Some(if host.len() == needed {
                        host.clone().into_bytes()
                    } else {
                        host.slice(0..needed).into_bytes()
                    });
                }
            }
        }
        let max_len = self.max_host_range_len(object_id)?;
        if len > max_len {
            return None;
        }
        let (range_start, range_end) = (range.start, range.end);
        let check = |((target, placement), handle): &PlacedBuffer| -> Option<bytes::Bytes> {
            if target.object != object_id || !placement.is_host() {
                return None;
            }
            let ByteRead::Range {
                byte_offset: offset,
                ..
            } = target.read
            else {
                return None;
            };
            let host = handle.as_host_opt()?;
            let end = offset.checked_add(host.len() as u64)?;
            if offset <= range_start && range_end <= end {
                let rel_start = usize::try_from(range_start - offset).ok()?;
                let rel_end = usize::try_from(range_end - offset).ok()?;
                return Some(host.slice_unaligned(rel_start..rel_end).into_bytes());
            }
            None
        };
        if self.sorted {
            return find_covering_sorted(
                &self.entries,
                object_id.0,
                range,
                max_len,
                |((t, _), _)| range_offset_key(t),
                check,
            );
        }
        self.entries.iter().find_map(check)
    }
}

#[cfg(test)]
mod tests {
    use vortex_array::buffer::BufferHandle;
    use vortex_buffer::{Alignment, ByteBuffer};

    use super::*;
    use crate::io::{
        ByteRead, DeviceId, FetchPriority, IoIntent, IoRequest, MemoryPlacement, ObjectId,
        ReadTarget,
    };

    #[test]
    fn carried_buffer_is_replaced_by_stronger_alignment() {
        let alignment = Alignment::of::<u64>();
        let bytes = ByteBuffer::copy_from_aligned([0; 9], alignment);
        let weak = ReadTarget::new(ObjectId(1), ByteRead::range(0, 8));
        let strong = ReadTarget::new(ObjectId(1), ByteRead::range_aligned(0, 8, alignment));
        let req = IoRequest::new(strong, IoIntent::Fetch(FetchPriority::Normal));
        // The pointer happens to be aligned, but the handle makes no such guarantee.
        let mut lucky = ReadBuffers::from_entries(vec![(
            weak,
            BufferHandle::new_host(bytes.slice_unaligned(..8)),
        )]);
        assert!(lucky.get_request(&req).is_none());
        assert!(!lucky.satisfies_request(&req));
        assert!(!lucky.ensure_subrange_entry(&req));

        for padding in [0, READ_BUFFERS_SORT_THRESHOLD] {
            let mut entries = vec![(weak, BufferHandle::new_host(bytes.slice_unaligned(1..)))];
            entries.extend((1..=padding).map(|i| {
                let target = ReadTarget::new(ObjectId(1), ByteRead::range(i as u64 * 8, 8));
                (target, BufferHandle::new_host(bytes.slice(..8)))
            }));
            let carried = ReadBuffers::from_entries(entries);
            assert!(!carried.satisfies_request(&req));
            let fetched =
                ReadBuffers::from_entries(vec![(strong, BufferHandle::new_host(bytes.slice(..8)))]);
            for mut bufs in [
                carried.clone().merged(fetched.clone()),
                fetched.merged(carried),
            ] {
                assert_eq!(bufs.total_bytes(), (padding + 1) * 8);
                assert!(bufs.satisfies_request(&req));
                assert!(bufs.ensure_subrange_entry(&req));
                assert!(
                    bufs.get(&weak)
                        .and_then(BufferHandle::as_host_opt)
                        .is_some_and(|host| alignment.is_ptr_aligned(host.as_ptr()))
                );
            }
        }
    }

    #[test]
    fn aligned_subrange_aliases_parent_and_upgrades_weak_exact_entry() {
        let obj = ObjectId(1);
        let alignment = Alignment::of::<u64>();
        let bytes = ByteBuffer::copy_from_aligned([7; 32], alignment);
        let parent = ReadTarget::new(obj, ByteRead::range(101, 32));
        let weak = ByteBuffer::full(7, 8).slice_unaligned(..);
        let child = ReadTarget::new(obj, ByteRead::range(109, 8));
        let req =
            IoRequest::new(child, IoIntent::Fetch(FetchPriority::Normal)).with_alignment(alignment);
        for padding in [0, READ_BUFFERS_SORT_THRESHOLD] {
            let mut entries = vec![
                (child, BufferHandle::new_host(weak.clone())),
                (parent, BufferHandle::new_host(bytes.clone())),
            ];
            entries.extend((0..padding).map(|i| {
                let target = ReadTarget::new(obj, ByteRead::range(i as u64, 8));
                (target, BufferHandle::new_host(bytes.slice(..8)))
            }));
            let mut buffers = ReadBuffers::from_entries(entries);
            assert!(buffers.get_request(&req).is_none());
            assert!(buffers.satisfies_request(&req));
            assert!(buffers.ensure_subrange_entry(&req));
            assert_eq!(buffers.len(), padding + 2);
            let slice = buffers
                .get_request(&req)
                .and_then(BufferHandle::as_host_opt)
                .expect("aligned slice");
            assert_eq!(slice.as_ptr(), bytes[8..].as_ptr());
            assert_eq!(slice.len(), 8);
        }
    }

    #[test]
    fn subrange_requires_declared_and_delivered_coverage_without_overflow() {
        let obj = ObjectId(1);
        for (base, declared, actual, start) in [
            (0, 32, 12, 8),
            (0, 12, 32, 8),
            (u64::MAX - 15, 32, 32, u64::MAX - 15),
            (u64::MAX - 16, 16, 16, u64::MAX - 7),
        ] {
            let target = ReadTarget::new(obj, ByteRead::range(base, declared));
            let buf = BufferHandle::new_host(ByteBuffer::full(0, actual));
            let mut buffers = ReadBuffers::from_entries(vec![(target, buf)]);
            let req = IoRequest::new(
                ReadTarget::new(obj, ByteRead::range(start, 8)),
                IoIntent::Fetch(FetchPriority::Normal),
            );
            assert!(!buffers.satisfies_request(&req));
            assert!(!buffers.ensure_subrange_entry(&req));
        }
    }

    #[test]
    fn read_buffers_satisfies_request_enclosing_range() {
        let obj = ObjectId(1);
        let other_obj = ObjectId(2);
        let parent_req = IoRequest::new(
            ReadTarget::new(
                obj,
                ByteRead::range_aligned(100, 64, Alignment::of::<u64>()),
            ),
            IoIntent::Fetch(FetchPriority::Normal),
        );
        let mut bufs = ReadBuffers::from_entries(vec![(
            parent_req.target,
            BufferHandle::new_host(ByteBuffer::copy_from_aligned(
                [0; 64],
                Alignment::of::<u64>(),
            )),
        )]);

        let exact = IoRequest::new(
            ReadTarget::new(obj, ByteRead::range(100, 64)),
            IoIntent::Fetch(FetchPriority::Normal),
        );
        assert!(bufs.satisfies_request(&exact));

        let inner = IoRequest::new(
            ReadTarget::new(obj, ByteRead::range(110, 16)),
            IoIntent::Fetch(FetchPriority::Normal),
        );
        assert!(bufs.satisfies_request(&inner));
        // A covering buffer's alignment does not apply at arbitrary offsets.
        assert_eq!(
            bufs.slice_range(obj, 110..126).as_deref(),
            Some(&[0; 16][..])
        );
        assert!(bufs.ensure_subrange_entry(&inner));
        assert_eq!(bufs.get(&inner.target).map(|b| b.len()), Some(16));

        let aligned_inner = IoRequest::new(
            ReadTarget::new(
                obj,
                ByteRead::range_aligned(110, 16, Alignment::of::<u64>()),
            ),
            IoIntent::Fetch(FetchPriority::Normal),
        );
        assert!(!bufs.satisfies_request(&aligned_inner));
        assert!(!bufs.ensure_subrange_entry(&aligned_inner));

        let oob = IoRequest::new(
            ReadTarget::new(obj, ByteRead::range(150, 32)),
            IoIntent::Fetch(FetchPriority::Normal),
        );
        assert!(!bufs.satisfies_request(&oob));
        assert!(!bufs.ensure_subrange_entry(&oob));

        let wrong_obj = IoRequest::new(
            ReadTarget::new(other_obj, ByteRead::range(110, 16)),
            IoIntent::Fetch(FetchPriority::Normal),
        );
        assert!(!bufs.satisfies_request(&wrong_obj));
        assert!(!bufs.ensure_subrange_entry(&wrong_obj));
    }

    #[test]
    fn find_covering_sorted_matches_linear_oracle_across_varied_ranges() {
        #[derive(Clone, Copy, Debug)]
        struct Entry {
            obj: u32,
            is_suffix: bool,
            offset: u64,
            len: u64,
            is_host: bool,
            align: usize,
        }

        let mut rng = 0xD1B5_4A32_D192_ED03_u64;
        let mut next = || {
            rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
            rng
        };

        for _ in 0..32 {
            let mut entries = Vec::new();
            let mut max_lens = [0_u64; 5];
            for _ in 0..64 {
                let obj = (next() % 4) as u32 + 1;
                let is_suffix = next() % 10 == 0;
                let is_host = next() % 8 != 0;
                let offset = if is_suffix { 0 } else { next() % 256 };
                let len = match next() % 5 {
                    0 => 0,
                    1 => 1,
                    2 => (next() % 16) + 1,
                    3 => (next() % 64) + 16,
                    _ => (next() % 128) + 64,
                };
                let align = 1usize << (next() % 4);
                entries.push(Entry {
                    obj,
                    is_suffix,
                    offset,
                    len,
                    is_host,
                    align,
                });
                if is_host && !is_suffix {
                    max_lens[obj as usize] = max_lens[obj as usize].max(len);
                }
            }
            entries.sort_unstable_by_key(|e| (e.obj, e.is_suffix, e.offset, e.len, !e.is_host));

            for obj in 1..=5_u32 {
                let max_len = if (obj as usize) < max_lens.len() {
                    max_lens[obj as usize]
                } else {
                    0
                };
                for _ in 0..80 {
                    let start = next() % 300;
                    let req_len = match next() % 5 {
                        0 => 0,
                        1 => 1,
                        2 => (next() % 12) + 1,
                        3 => (next() % 80) + 1,
                        _ => (next() % 200) + 1,
                    };
                    let end = start + req_len;
                    let req_align = 1usize << (next() % 4);

                    let accept = |e: &Entry| -> Option<Entry> {
                        if e.obj != obj || e.is_suffix || !e.is_host {
                            return None;
                        }
                        let e_end = e.offset.checked_add(e.len)?;
                        if e.offset <= start
                            && end <= e_end
                            && e.align >= req_align
                            && ((start - e.offset) as usize).is_multiple_of(req_align)
                        {
                            Some(*e)
                        } else {
                            None
                        }
                    };

                    let linear = entries.iter().find_map(accept);
                    let sorted = find_covering_sorted(
                        &entries,
                        obj,
                        start..end,
                        max_len,
                        |e| (e.obj, e.is_suffix, e.offset),
                        accept,
                    );

                    assert_eq!(
                        sorted.is_some(),
                        linear.is_some(),
                        "existence mismatch for obj={obj}, range={start}..{end}, align={req_align}, max_len={max_len}"
                    );
                    if let Some(hit) = sorted {
                        assert!(accept(&hit).is_some());
                    }
                }
            }
        }
    }

    #[test]
    fn sorted_read_buffers_stays_sorted_across_ensure_subrange_and_matches_oracle() {
        let objects = [ObjectId(1), ObjectId(2), ObjectId(3)];
        let data: Vec<Vec<u8>> = objects
            .iter()
            .map(|id| {
                (0..512_usize)
                    .map(|i| ((i as u32 + id.0 * 31) & 0xFF) as u8)
                    .collect()
            })
            .collect();

        let mut entries: Vec<PlacedBuffer> = Vec::new();
        for (oi, &obj) in objects.iter().enumerate() {
            // Mix overlapping, adjacent, non-overlapping, Suffix, and Device ranges (> 16 total).
            for &(off, len, align_pow) in &[
                (0_u64, 64_u32, 3_u32),
                (32, 96, 2),
                (128, 64, 3),
                (192, 32, 0),
                (256, 128, 3),
                (300, 16, 0),
                (400, 64, 3),
            ] {
                let align = Alignment::new(1 << align_pow);
                let slice = &data[oi][off as usize..(off as usize + len as usize)];
                let buf = ByteBuffer::copy_from_aligned(slice, align);
                entries.push((
                    (
                        ReadTarget::new(obj, ByteRead::range_aligned(off, len, align)),
                        MemoryPlacement::Host,
                    ),
                    BufferHandle::new_host(buf),
                ));
            }
            entries.push((
                (
                    ReadTarget::new(obj, ByteRead::suffix(32)),
                    MemoryPlacement::Host,
                ),
                BufferHandle::new_host(ByteBuffer::copy_from(&data[oi][480..512])),
            ));
            entries.push((
                (
                    ReadTarget::new(obj, ByteRead::range(200, 48)),
                    MemoryPlacement::Device(DeviceId(0)),
                ),
                BufferHandle::new_host(ByteBuffer::copy_from(&data[oi][200..248])),
            ));
        }

        let mut bufs = ReadBuffers::from_placed_entries(entries.clone());
        assert!(bufs.sorted);

        let linear_satisfies = |req: &IoRequest| -> bool {
            let ByteRead::Range {
                byte_offset,
                len_bytes,
                alignment,
            } = req.target.read
            else {
                return false;
            };
            let end = byte_offset + u64::from(len_bytes);
            entries.iter().any(|((t, p), b)| {
                if t.object != req.target.object || !p.is_host() {
                    return false;
                }
                let ByteRead::Range {
                    byte_offset: base,
                    len_bytes: len,
                    ..
                } = t.read
                else {
                    return false;
                };
                if byte_offset < base || end > base + u64::from(len) || !b.is_aligned_to(alignment)
                {
                    return false;
                }
                ((byte_offset - base) as usize).is_multiple_of(usize::from(alignment))
            })
        };

        for (oi, &obj) in objects.iter().enumerate() {
            for off in (0..500_u64).step_by(11) {
                for &len in &[8_u32, 16, 40, 100] {
                    for &align in &[Alignment::new(1), Alignment::of::<u64>()] {
                        let req = IoRequest::new(
                            ReadTarget::new(obj, ByteRead::range_aligned(off, len, align)),
                            IoIntent::Fetch(FetchPriority::Normal),
                        );
                        let expected = linear_satisfies(&req);
                        assert_eq!(bufs.satisfies_request(&req), expected);
                        if align == Alignment::new(1) {
                            // Exercise `slice_range` before `ensure_subrange_entry` inserts an
                            // exact entry, covering the binary-search fallback path directly.
                            let sliced = bufs.slice_range(obj, off..(off + u64::from(len)));
                            assert_eq!(sliced.is_some(), expected);
                            if let Some(bytes) = sliced {
                                assert_eq!(
                                    bytes.as_ref(),
                                    &data[oi][off as usize..(off as usize + len as usize)]
                                );
                            }
                        }
                        let inserted = bufs.ensure_subrange_entry(&req);
                        assert_eq!(inserted, expected);
                        assert!(
                            bufs.sorted,
                            "ensure_subrange_entry must keep ReadBuffers sorted"
                        );
                        if inserted {
                            let handle = bufs.get_request(&req).expect("inserted entry");
                            assert_eq!(
                                handle.as_host().as_slice(),
                                &data[oi][off as usize..(off as usize + len as usize)]
                            );
                        }
                    }
                }
            }
        }

        // Verify entries are strictly non-decreasing by `placed_target_key`.
        assert!(bufs.entries.windows(2).all(
            |w| placed_target_key(&w[0].0.0, w[0].0.1) < placed_target_key(&w[1].0.0, w[1].0.1)
        ));
    }
}
