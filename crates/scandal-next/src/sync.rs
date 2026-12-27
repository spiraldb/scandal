//! The locks and atomics of the registry and its slots, which are Loom's in a model.

#[cfg(not(all(loom, feature = "loom")))]
pub use parking_lot::{Mutex, MutexGuard};
#[cfg(not(all(loom, feature = "loom")))]
pub use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize};

#[cfg(all(loom, feature = "loom"))]
pub use loom::sync::MutexGuard;
#[cfg(all(loom, feature = "loom"))]
pub use loom::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize};

/// With the interface of `parking_lot`.
#[cfg(all(loom, feature = "loom"))]
#[derive(Default)]
pub struct Mutex<T>(loom::sync::Mutex<T>);

#[cfg(all(loom, feature = "loom"))]
impl<T> Mutex<T> {
    pub fn new(value: T) -> Self {
        Self(loom::sync::Mutex::new(value))
    }
    pub fn lock(&self) -> MutexGuard<'_, T> {
        self.0.lock().unwrap()
    }
    pub fn try_lock(&self) -> Option<MutexGuard<'_, T>> {
        self.0.try_lock().ok()
    }
    pub fn get_mut(&mut self) -> &mut T {
        self.0.get_mut().unwrap()
    }
}

#[cfg(not(all(loom, feature = "loom")))]
pub use std::sync::OnceLock;

/// With the interface of `std`, for a value that one thread sets.
#[cfg(all(loom, feature = "loom"))]
pub struct OnceLock<T> {
    cell: std::sync::OnceLock<T>,
    is_set: AtomicBool,
}

#[cfg(all(loom, feature = "loom"))]
impl<T> OnceLock<T> {
    pub fn new() -> Self {
        Self {
            cell: std::sync::OnceLock::new(),
            is_set: AtomicBool::new(false),
        }
    }
    pub fn get(&self) -> Option<&T> {
        if self.is_set.load(std::sync::atomic::Ordering::Acquire) {
            self.cell.get()
        } else {
            None
        }
    }
    pub fn set(&self, value: T) -> Result<(), T> {
        self.cell.set(value)?;
        self.is_set
            .store(true, std::sync::atomic::Ordering::Release);
        Ok(())
    }
}

/// Index into the per-operation lock counters.
#[derive(Clone, Copy)]
pub(crate) enum Operation {
    Scan,
    Register,
    Issue,
    Complete,
    Other,
}

#[cfg(feature = "counters")]
pub(crate) use crate::counters::{Guard, lock, try_lock};
#[cfg(not(feature = "counters"))]
pub(crate) use MutexGuard as Guard;
#[cfg(not(feature = "counters"))]
#[inline]
pub(crate) fn lock<T>(mutex: &Mutex<T>, _: Operation) -> Guard<'_, T> {
    mutex.lock()
}
#[cfg(not(feature = "counters"))]
#[inline]
pub(crate) fn try_lock<T>(mutex: &Mutex<T>, _: Operation) -> Option<Guard<'_, T>> {
    mutex.try_lock()
}
