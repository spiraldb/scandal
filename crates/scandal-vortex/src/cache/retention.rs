use scandal::kernel::RowSet;

/// Retention requested for decoded segments. Actual pinning depends on available space.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub enum SegmentCacheTier {
    /// Retain only if the physical segment is reused across windows.
    #[default]
    None,
    /// Allow LRU eviction under memory pressure.
    Transient,
    /// Prefer the separate pinned LRU tier, falling back to transient storage for oversized entries.
    Pinned,
}

impl SegmentCacheTier {
    /// Values shared across code chunks have a longer lifetime than a single
    /// chunk's values shared by adjacent windows.
    #[must_use]
    pub const fn dictionary_values(single_chunk: bool, full_window: bool) -> Self {
        if !single_chunk {
            Self::Pinned
        } else if !full_window {
            Self::Transient
        } else {
            Self::None
        }
    }

    /// A logical row selection alone does not imply another consumer. A physical
    /// window, partial list element access or a large shared split can justify reuse.
    #[inline]
    #[must_use]
    pub fn should_cache(
        self,
        segment_rows: u64,
        window_rows: u64,
        rows: Option<&RowSet>,
        in_list_elements: bool,
        shared_owner: bool,
    ) -> bool {
        self != Self::None
            || window_rows < segment_rows
            || (in_list_elements && rows.is_some_and(|r| r.len() < window_rows))
            || (shared_owner
                && segment_rows > 65_536
                && rows.is_some_and(|r| !r.is_empty() && r.len() < segment_rows))
    }
}
