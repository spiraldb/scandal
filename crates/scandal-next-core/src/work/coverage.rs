#![expect(
    clippy::disallowed_types,
    clippy::cast_possible_truncation,
    clippy::expect_used,
    clippy::unwrap_used,
    reason = "Partitions check their size at construction. Gaps, overlaps and poisoned subscriber lists violate coverage invariants."
)]
//! Settlement covers each known page exactly once per intersection.
use super::{AcqRel, Arc, AtomicUsize, OnceLock, Range};
use std::sync::atomic::AtomicU64;

#[cfg(all(loom, feature = "loom"))]
use loom::sync::Mutex;
#[cfg(not(all(loom, feature = "loom")))]
use std::sync::Mutex;

type Pages<T, W> = Arc<[Slot<T, W>]>;

/// Physical indices, preserving holes in the layout but never reporting empty intersections.
pub fn intersections<'a, T>(
    parts: &'a [T],
    span: &Range<u64>,
    rows: impl Fn(&T) -> &Range<u64> + 'a,
) -> impl Iterator<Item = usize> + 'a {
    let begin = parts.partition_point(|p| rows(p).end <= span.start);
    let end = if span.is_empty() {
        begin
    } else {
        parts.partition_point(|p| rows(p).start < span.end)
    };
    (begin..end).filter(move |&i| !rows(&parts[i]).is_empty())
}

/// Only the next prefix can be transferred. Children use file-local coordinates
/// and return their deliveries to the same scan, even when settled out of order.
pub struct Partition {
    next: AtomicUsize,
    end: usize,
    pub(super) remaining: Arc<AtomicUsize>,
}

impl Partition {
    pub(super) fn new(rows: u64) -> Self {
        let end = usize::try_from(rows).expect("partition must fit in the address space");
        Self {
            next: AtomicUsize::new(0),
            end,
            remaining: Arc::new(AtomicUsize::new(end)),
        }
    }

    fn take(&self, rows: &Range<u64>) {
        assert!(rows.start <= rows.end && rows.end <= self.end as u64);
        self.next
            .compare_exchange(
                rows.start as usize,
                rows.end as usize,
                AcqRel,
                super::Acquire,
            )
            .expect("non-contiguous partition");
    }

    pub fn split(&self, rows: Range<u64>) -> Self {
        self.take(&rows);
        Self {
            next: AtomicUsize::new(0),
            end: (rows.end - rows.start) as usize,
            remaining: Arc::clone(&self.remaining),
        }
    }

    pub fn stretch<F, T, W>(
        &self,
        rows: Range<u64>,
        known: Arc<[Pages<T, W>]>,
    ) -> Stretch<F, T, W> {
        self.take(&rows);
        Stretch {
            rows,
            known,
            decided: OnceLock::new(),
            delivered: OnceLock::new(),
            remaining: Arc::clone(&self.remaining),
        }
    }

    /// Reject exactly the part that hasn't been issued.
    pub fn finish(&self) {
        let start = self.next.swap(self.end, AcqRel);
        self.remaining.fetch_sub(self.end - start, AcqRel);
    }
}

pub struct Stretch<F, T = (), W = ()> {
    rows: Range<u64>,
    decided: OnceLock<F>,
    known: Arc<[Pages<T, W>]>,
    remaining: Arc<AtomicUsize>,
    delivered: OnceLock<()>,
}

impl<F, T, W> Stretch<F, T, W> {
    pub fn deliver(&self) {
        assert!(self.decided().is_some());
        self.delivered.get_or_init(|| {
            self.remaining
                .fetch_sub((self.rows.end - self.rows.start) as usize, AcqRel);
        });
    }

    pub fn decided(&self) -> Option<&F> {
        self.decided.get()
    }

    pub fn settle(&self, facts: F, mut ready: impl FnMut(usize, Range<usize>)) {
        assert!(self.decided.set(facts).is_ok());
        for (node, pages) in self.known.iter().enumerate() {
            self.cover(node, pages, &mut ready);
        }
    }

    fn cover(
        &self,
        node: usize,
        pages: &[Slot<T, W>],
        ready: &mut impl FnMut(usize, Range<usize>),
    ) {
        let mut run = 0..0;
        for i in intersections(pages, &self.rows, |page| &page.rows) {
            let page = &pages[i];
            let n = self.rows.end.min(page.rows.end) - self.rows.start.max(page.rows.start);
            let before = page
                .left
                .try_update(AcqRel, super::Acquire, |v| v.checked_sub(n as usize))
                .expect("overlapping coverage");
            if before == n as usize {
                if run.end != i {
                    if !run.is_empty() {
                        ready(node, run)
                    }
                    run = i..i;
                }
                run.end += 1;
            }
        }
        if !run.is_empty() {
            ready(node, run)
        }
    }
}

// Synchronous recipes never register waiters. Serialize a cold parse through the same
// slot, publishing only complete values. A miss may try again after its inputs land.
impl<T> Slot<T> {
    pub fn try_make<E>(
        &self,
        make: impl FnOnce() -> Result<Option<T>, E>,
    ) -> Result<Option<&T>, E> {
        if let Some(value) = self.value.get() {
            return Ok(Some(value));
        }
        let _maker = self.users.lock().unwrap_or_else(|e| e.into_inner());
        if self.value.get().is_none()
            && let Some(value) = make()?
        {
            assert!(self.value.set(value).is_ok());
        }
        Ok(self.value.get())
    }
}

/// A page's key and coverage travel with its single assignment.
pub struct Slot<T, W = std::convert::Infallible> {
    pub(super) users: Mutex<Vec<W>>,
    pub rows: Range<u64>,
    value: OnceLock<T>,
    /// Issue time plus one, zero until pulled. Only byte slots use this estimate.
    pub issued: AtomicU64,
    left: AtomicUsize,
}

impl<T, W> Slot<T, W> {
    pub fn new(rows: Range<u64>) -> Self {
        Self {
            users: Mutex::default(),
            left: AtomicUsize::new(
                (rows.end - rows.start)
                    .try_into()
                    .expect("page must fit in the address space"),
            ),
            rows,
            value: OnceLock::new(),
            issued: AtomicU64::new(0),
        }
    }

    pub fn get(&self) -> Option<&T> {
        self.value.get()
    }

    pub fn any_waiter(&self, needed: impl FnMut(&W) -> bool) -> bool {
        self.users.lock().unwrap().iter().any(needed)
    }

    /// Queue the maker before exposing the first waiter to another subscriber.
    /// Neither a no-op start callback nor publication around the waiters is possible.
    /// ```compile_fail
    /// let slot = scandal_next_core::work::Slot::<u8,()>::new(0..1);
    /// slot.value.set(1).unwrap();
    /// ```
    pub fn require<M: Clone>(
        &self,
        user: W,
        makers: &mut Vec<M>,
        maker: &M,
        ready: impl FnOnce(W),
    ) {
        let mut users = self.users.lock().unwrap();
        if self.value.get().is_some() {
            drop(users);
            return ready(user);
        }
        if users.is_empty() {
            makers.push(maker.clone())
        }
        users.push(user);
    }

    /// A passive loan may fill an unused input, never overtake its maker.
    pub fn offer(&self, value: T) {
        let users = self.users.lock().unwrap();
        if users.is_empty() {
            let unused = self.value.set(value);
            drop(users);
            drop(unused);
        }
    }

    pub fn land(&self, value: T, ready: impl Fn(W)) {
        let mut users = self.users.lock().unwrap();
        assert!(self.value.set(value).is_ok());
        let detached = std::mem::take(&mut *users);
        drop(users);
        detached.into_iter().for_each(ready);
    }
}
