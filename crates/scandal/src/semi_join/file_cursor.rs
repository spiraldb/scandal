//! Persistent `FileCursor` for sorted `SemiJoin` probing.

/// Persistent cursor tracking the current zone and global `seek_hint` across `SemiJoin` steps.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct FileCursor {
    pub zone_idx: usize,
    pub seek_hint: u64,
}

impl FileCursor {
    /// Creates a new `FileCursor` at zone 0.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}
