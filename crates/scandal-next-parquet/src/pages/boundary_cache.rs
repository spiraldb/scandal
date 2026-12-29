//! Bounded reuse of decompressed pages across windows of one physical group.

use std::collections::VecDeque;
use std::fmt;
use std::ops::Range;

use parking_lot::RwLock;
use rustc_hash::FxHashMap;

const MAX_ENTRIES: usize = 64;
const MAX_BYTES: usize = 16 * 1024 * 1024;
const MAX_PAGE_BYTES: usize = 4 * 1024 * 1024;

type PageKey = (u64, usize);

struct Pages<P> {
    entries: FxHashMap<PageKey, (P, usize)>,
    order: VecDeque<PageKey>,
    bytes: usize,
}

/// FIFO of decoded page handles shared by readers of one immutable group.
/// The format supplies the physical offset and stored length as the key.
/// Retention ends with the group and never exceeds 64 entries or 16 MiB.
pub struct BoundaryPageCache<P> {
    pages: RwLock<Pages<P>>,
}

impl<P> Default for BoundaryPageCache<P> {
    fn default() -> Self {
        Self {
            pages: RwLock::new(Pages {
                entries: FxHashMap::default(),
                order: VecDeque::new(),
                bytes: 0,
            }),
        }
    }
}

impl<P> fmt::Debug for BoundaryPageCache<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let pages = self.pages.read();
        f.debug_struct("BoundaryPageCache")
            .field("entries", &pages.entries.len())
            .field("bytes", &pages.bytes)
            .finish()
    }
}

impl<P: Clone> BoundaryPageCache<P> {
    /// A page already needed for this window can be shared across a window
    /// edge. A whole-group reader can also issue separate probes within a
    /// page. All bounds are half-open and relative to the group.
    #[inline]
    #[must_use]
    pub fn should_cache(
        page: Range<u64>,
        rows: u64,
        window: &Range<u64>,
        requested: Option<Range<u64>>,
    ) -> bool {
        page.start < window.start
            || page.end > window.end
            || (window.start == 0
                && window.end == rows
                && requested.is_some_and(|r| r.start > page.start || r.end < page.end))
    }

    /// Clone a resident handle without changing eviction order.
    #[inline]
    #[must_use]
    pub fn get(&self, key: (u64, usize)) -> Option<P> {
        self.pages
            .read()
            .entries
            .get(&key)
            .map(|(page, _)| page.clone())
    }

    /// Admit an independently owned page charged by its decoded size.
    /// Oversized pages and concurrent duplicates leave the FIFO untouched.
    #[inline]
    pub fn insert(&self, key: (u64, usize), page: &P, bytes: usize) {
        if bytes > MAX_PAGE_BYTES {
            return;
        }
        let mut evicted = Vec::new();
        {
            let mut pages = self.pages.write();
            if pages.entries.contains_key(&key) {
                return;
            }
            while (pages.entries.len() >= MAX_ENTRIES || pages.bytes + bytes > MAX_BYTES)
                && let Some(oldest) = pages.order.pop_front()
            {
                if let Some((old_page, cost)) = pages.entries.remove(&oldest) {
                    pages.bytes -= cost;
                    evicted.push(old_page);
                }
            }
            pages.entries.insert(key, (page.clone(), bytes));
            pages.order.push_back(key);
            pages.bytes += bytes;
        }
        drop(evicted);
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::{BoundaryPageCache, MAX_ENTRIES, MAX_PAGE_BYTES};

    #[test]
    fn window_edges_take_precedence_over_probe_bounds() {
        let page = 10..20;
        let eligible = |window, requested| {
            BoundaryPageCache::<()>::should_cache(page.clone(), 30, &window, requested)
        };
        assert!(eligible(0..19, None));
        assert!(eligible(11..30, None));
        assert!(!eligible(10..20, Some(11..19)));
        assert!(!eligible(0..30, Some(10..20)));
        assert!(!eligible(0..30, None));
        assert!(eligible(0..30, Some(11..20)));
        assert!(eligible(0..30, Some(10..19)));
    }

    #[test]
    fn duplicate_and_oversized_pages_cannot_refresh_or_displace_entries() {
        struct Counted<'a>(&'a Cell<usize>);

        impl Clone for Counted<'_> {
            fn clone(&self) -> Self {
                self.0.set(self.0.get() + 1);
                Self(self.0)
            }
        }

        let clones = Cell::new(0);
        let page = Counted(&clones);
        let cache = BoundaryPageCache::default();
        for len in 1..=MAX_ENTRIES {
            cache.insert((0, len), &page, 1024);
        }
        cache.insert((0, 1), &page, MAX_PAGE_BYTES);
        cache.insert((1, 1), &page, usize::MAX);
        assert_eq!(clones.get(), MAX_ENTRIES);
        assert!(cache.get((1, 1)).is_none());
        assert!(cache.get((0, 1)).is_some());
        cache.insert((1, 1), &page, 1024);
        assert!(cache.get((0, 1)).is_none());
        assert!(cache.get((0, 2)).is_some());
        assert!(cache.get((1, 1)).is_some());
    }

    #[test]
    fn decoded_cost_evicts_multiple_small_pages_at_the_byte_limit() {
        let cache = BoundaryPageCache::default();
        for id in 0..8 {
            cache.insert((id, 1), &id, MAX_PAGE_BYTES / 2);
        }
        assert_eq!(cache.get((0, 1)), Some(0));
        cache.insert((8, 1), &8, MAX_PAGE_BYTES);
        for id in 0..=8 {
            assert_eq!(cache.get((id, 1)), (id >= 2).then_some(id));
        }
    }
}
