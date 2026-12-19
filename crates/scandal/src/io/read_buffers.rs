use crate::io::read_batch::PlacedBuffer;
use crate::io::{ByteRead, IoRequest, ReadTarget};
use std::ops::Range;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::ByteBuffer;

const READ_BUFFERS_SORT_THRESHOLD: usize = 16;

#[inline]
const fn read_target_key(target: &ReadTarget) -> (u32, u8, u64, u32) {
    match target.read {
        crate::io::ByteRead::Range {
            byte_offset: offset,
            len_bytes: len,
            ..
        } => (target.object.0, 0, offset, len),
        crate::io::ByteRead::Suffix { len_bytes: len } => (target.object.0, 1, 0, len),
    }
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
    sorted: bool,
}

impl ReadBuffers {
    /// Creates an empty `ReadBuffers` handle.
    #[must_use]
    pub fn empty() -> Self {
        Self {
            entries: Vec::new(),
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
        Self { entries, sorted }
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
    fn host_subrange(&self, req: &IoRequest) -> Option<(&ByteBuffer, &[u8])> {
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
        self.entries.iter().find_map(|((target, placement), buf)| {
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
        })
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
        if let Some(i) = exact {
            // Alignment is not part of the sort key. Upgrade a weak match in place.
            self.entries[i] = entry;
        } else {
            self.entries.push(entry);
            self.sorted = false;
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
        for ((target, placement), handle) in &self.entries {
            if target.object != object_id || !placement.is_host() {
                continue;
            }
            let crate::io::ByteRead::Range {
                byte_offset: offset,
                ..
            } = target.read
            else {
                continue;
            };
            let Some(host) = handle.as_host_opt() else {
                continue;
            };
            let Some(end) = offset.checked_add(host.len() as u64) else {
                continue;
            };
            if offset <= range.start && range.end <= end {
                let rel_start = usize::try_from(range.start - offset).ok()?;
                let rel_end = usize::try_from(range.end - offset).ok()?;
                return Some(host.slice_unaligned(rel_start..rel_end).into_bytes());
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use vortex_array::buffer::BufferHandle;
    use vortex_buffer::{Alignment, ByteBuffer};

    use super::*;
    use crate::io::{ByteRead, FetchPriority, IoIntent, IoRequest, ObjectId, ReadTarget};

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
}
