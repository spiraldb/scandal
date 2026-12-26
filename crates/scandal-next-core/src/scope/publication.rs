//! Loom has no OnceLock. Model set and get as individual linearizable
//! operations, including the second read under the listener lock. References
//! survive the guard because the inner cell can never be cleared.
use loom::sync::RwLock;

pub(super) struct OnceLock<T> {
    gate: RwLock<()>,
    value: std::sync::OnceLock<T>,
}

impl<T> OnceLock<T> {
    pub(super) fn new() -> Self {
        Self { gate: RwLock::new(()), value: std::sync::OnceLock::new() }
    }

    pub(super) fn get(&self) -> Option<&T> {
        let _guard = self.gate.read().unwrap();
        self.value.get()
    }

    pub(super) fn set(&self, value: T) -> Result<(), T> {
        let _guard = self.gate.write().unwrap();
        self.value.set(value)
    }
}
