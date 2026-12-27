//! Settlement covers each known page exactly once per intersection.
use super::{AcqRel, AtomicUsize, Arc, OnceLock, Range};

#[cfg(all(loom, feature="loom"))]
use loom::sync::Mutex;
#[cfg(not(all(loom, feature="loom")))]
use std::sync::Mutex;

type Pages<T,W> = Arc<[Slot<T,W>]>;

pub struct Stretch<F,T=(),W=()> {
    pub rows: Range<u64>,
    decided: OnceLock<F>,
    known: Arc<[Pages<T,W>]>,
    pub(super) delivered: OnceLock<()>,
}

impl<F,T,W> Stretch<F,T,W> {
    pub fn new(rows: Range<u64>, known: Arc<[Pages<T,W>]>) -> Self {
        Self { rows, decided: OnceLock::new(), known,
            delivered: OnceLock::new() }
    }

    pub fn decided(&self) -> Option<&F> { self.decided.get() }

    pub fn settle(&self, facts:F, mut ready:impl FnMut(usize,Range<usize>)) {
        assert!(self.decided.set(facts).is_ok());
        for (node,pages) in self.known.iter().enumerate() {
            self.cover(node,pages,&mut ready);
        }
    }

    fn cover(&self,node:usize,pages:&[Slot<T,W>],ready:&mut impl FnMut(usize,Range<usize>)) {
        let from = pages.partition_point(|p| p.rows.end <= self.rows.start);
        let mut run = from..from;
        for (i,page) in pages.iter().enumerate().skip(from) {
            if page.rows.start >= self.rows.end { break }
            let n = self.rows.end.min(page.rows.end) - self.rows.start.max(page.rows.start);
            if n == 0 { continue }
            let before = page.left.fetch_update(AcqRel,super::Acquire,|v| v.checked_sub(n as usize))
                .expect("overlapping coverage");
            if before == n as usize {
                if run.end != i {
                    if !run.is_empty() { ready(node,run) }
                    run = i..i;
                }
                run.end += 1;
            }
        }
        if !run.is_empty() { ready(node,run) }
    }
}

// Synchronous recipes never register waiters. Serialize a cold parse through the same
// slot, publishing only complete values. A miss may try again after its inputs land.
impl<T> Slot<T> {
    pub fn try_make<E>(&self, make:impl FnOnce()->Result<Option<T>,E>) -> Result<Option<&T>,E> {
        if let Some(value) = self.value.get() { return Ok(Some(value)) }
        let _maker = self.users.lock().unwrap();
        if self.value.get().is_none() && let Some(value) = make()? {
            assert!(self.value.set(value).is_ok());
        }
        Ok(self.value.get())
    }
}

/// A page's key and coverage travel with its single assignment.
pub struct Slot<T,W=()> {
    users: Mutex<Vec<W>>,
    pub rows: Range<u64>,
    pub value: OnceLock<T>,
    left: AtomicUsize,
}

impl<T,W> Slot<T,W> {
    pub fn new(rows: Range<u64>) -> Self {
        Self { users: Mutex::default(), left: AtomicUsize::new((rows.end-rows.start).try_into().unwrap()),
               rows, value: OnceLock::new() }
    }

    /// Subscribe or consume. The first subscriber starts the maker.
    pub fn require(&self, user: W, start: impl FnOnce(), ready: impl FnOnce(W)) {
        let mut users = self.users.lock().unwrap();
        if self.value.get().is_some() {
            drop(users);
            return ready(user)
        }
        users.push(user);
        let first = users.len() == 1;
        drop(users);
        if first { start() }
    }

    pub fn land(&self, value: T, ready: impl Fn(W)) {
        let mut users = self.users.lock().unwrap();
        assert!(self.value.set(value).is_ok());
        let detached = std::mem::take(&mut *users);
        drop(users);
        detached.into_iter().for_each(ready);
    }

}
