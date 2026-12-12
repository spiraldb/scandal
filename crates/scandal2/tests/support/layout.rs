use parking_lot::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use scandal2::{Layout, Region};

const PAGE_SIZE: u64 = 256;

struct Page {
    start: u64,
    sizes: Vec<usize>,
}

/// A flat sequence of row groups or a manifest with a single cached page of files.
pub struct Table {
    len: u64,
    manifest: Option<Mutex<Option<Page>>>,
    visits: AtomicUsize,
    pages: AtomicUsize,
    max_visits: usize,
}

impl Table {
    pub fn flat(groups: u64) -> Self {
        Self {
            len: groups,
            manifest: None,
            visits: AtomicUsize::new(0),
            pages: AtomicUsize::new(0),
            max_visits: usize::MAX,
        }
    }

    pub fn lazy(files: u64) -> Self {
        Self {
            manifest: Some(Mutex::new(None)),
            ..Self::flat(files)
        }
    }

    pub fn limit_visits(mut self, max: usize) -> Self {
        self.max_visits = max;
        self
    }

    pub fn visits(&self) -> usize {
        self.visits.load(Ordering::Relaxed)
    }

    /// Counts manifest page loads, including reloads after eviction.
    pub fn pages(&self) -> usize {
        self.pages.load(Ordering::Relaxed)
    }

    fn size(ordinal: u64) -> usize {
        match ordinal % 101 {
            0 => 65_536,
            1..=10 => 16_384,
            _ => 1024 << (ordinal % 3),
        }
    }
}

impl Layout for Table {
    fn len(&self) -> u64 {
        self.len
    }

    fn region(&self, ordinal: u64) -> Region {
        assert!(ordinal < self.len);
        let visited = self.visits.fetch_add(1, Ordering::Relaxed);
        assert!(
            visited < self.max_visits,
            "visit limit exceeded at {ordinal}"
        );

        let bytes = if let Some(manifest) = &self.manifest {
            let start = ordinal / PAGE_SIZE * PAGE_SIZE;
            let mut cache = manifest.lock();
            if cache.as_ref().is_none_or(|page| page.start != start) {
                let end = start.saturating_add(PAGE_SIZE).min(self.len);
                *cache = Some(Page {
                    start,
                    sizes: (start..end).map(Self::size).collect(),
                });
                self.pages.fetch_add(1, Ordering::Relaxed);
            }
            cache.as_ref().unwrap().sizes[usize::try_from(ordinal - start).unwrap()]
        } else {
            Self::size(ordinal)
        };

        Region {
            metadata: self.manifest.is_some(),
            bytes,
        }
    }
}
