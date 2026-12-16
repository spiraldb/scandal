use crate::io::ReadTarget;
use crate::io::read_batch::PlacedBuffer;
use std::ops::Range;
use vortex_array::buffer::BufferHandle;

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
        if self.sorted {
            let want = placed_target_key(target, placement);
            return self
                .entries
                .binary_search_by_key(&want, |((t, p), _)| placed_target_key(t, *p))
                .ok()
                .map(|idx| &self.entries[idx].1);
        }
        self.entries
            .iter()
            .find(|((t, p), _)| t == target && *p == placement)
            .map(|(_, b)| b)
    }

    /// Looks up an exact target and placement with sufficient declared alignment.
    #[must_use]
    pub fn get_request(&self, req: &crate::io::IoRequest) -> Option<&BufferHandle> {
        self.get_placed(&req.target, req.placement())
            .filter(|buf| buf.is_aligned_to(req.alignment()))
    }

    /// Returns `true` if `self` can satisfy `req` either by an exact `(target, placement)` match
    /// or, for unaligned `ByteRead::Range` requests, by an enclosing `ByteRead::Range` buffer for
    /// the same `(object, placement)`.
    #[must_use]
    pub fn satisfies_request(&self, req: &crate::io::IoRequest) -> bool {
        if self.get_request(req).is_some() {
            return true;
        }
        let crate::io::ByteRead::Range {
            byte_offset: offset,
            len_bytes: len,
            alignment,
        } = req.target.read
        else {
            return false;
        };
        if alignment != vortex_buffer::Alignment::of::<u8>() {
            return false;
        }
        let placement = req.placement();
        let Some(end) = offset.checked_add(u64::from(len)) else {
            return false;
        };
        self.entries.iter().any(|((t, p), buf)| {
            if t.object != req.target.object || *p != placement {
                return false;
            }
            if buf.as_host_opt().is_none() {
                return false;
            }
            let crate::io::ByteRead::Range {
                byte_offset: e_off,
                len_bytes: e_len,
                ..
            } = t.read
            else {
                return false;
            };
            let Some(e_end) = e_off.checked_add(u64::from(e_len)) else {
                return false;
            };
            e_off <= offset && end <= e_end
        })
    }

    /// Ensures `self` has an entry for `req.target` at `req.placement()`, slicing an enclosing
    /// host `ByteRead::Range` buffer zero-copy if needed.
    ///
    /// Returns `true` if `req` is present or was materialized, `false` otherwise.
    pub fn ensure_subrange_entry(&mut self, req: &crate::io::IoRequest) -> bool {
        if self.get_request(req).is_some() {
            return true;
        }
        let crate::io::ByteRead::Range {
            byte_offset: offset,
            len_bytes: len,
            alignment,
        } = req.target.read
        else {
            return false;
        };
        if alignment != vortex_buffer::Alignment::of::<u8>() {
            return false;
        }
        let Some(end) = offset.checked_add(u64::from(len)) else {
            return false;
        };
        let Ok(len_usize) = usize::try_from(len) else {
            return false;
        };
        let placement = req.placement();
        let sliced = self.entries.iter().find_map(|((t, p), buf)| {
            if t.object != req.target.object || *p != placement {
                return None;
            }
            let host = buf.as_host_opt()?;
            let crate::io::ByteRead::Range {
                byte_offset: e_off,
                len_bytes: e_len,
                ..
            } = t.read
            else {
                return None;
            };
            let e_end = e_off.checked_add(u64::from(e_len))?;
            if e_off <= offset && end <= e_end {
                let rel = usize::try_from(offset - e_off).ok()?;
                let rel_end = rel.checked_add(len_usize)?;
                if rel_end <= host.len() {
                    return Some(BufferHandle::new_host(host.slice_unaligned(rel..rel_end)));
                }
            }
            None
        });
        if let Some(buf) = sliced {
            self.entries.push(((req.target, placement), buf));
            self.sorted = false;
            true
        } else {
            false
        }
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
