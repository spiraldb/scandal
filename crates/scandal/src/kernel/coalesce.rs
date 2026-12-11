//! Physical read coalescing configuration (`CoalesceConfig`).

/// Byte-distance, total-span, and read-amplification bounds for physical read coalescing.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct CoalesceConfig {
    /// Maximum empty byte gap between adjacent merged ranges.
    pub distance: u64,
    /// Maximum total byte span (`end - aligned_start`) of a single coalesced read.
    pub max_size: u64,
    /// Maximum empty byte gap bridged unconditionally regardless of member sizes.
    ///
    /// Gaps in `(unconditional_gap..=distance]` are bridged only when total bridged waste stays
    /// within useful member bytes (`new_span <= 2 * new_useful_bytes`), preventing sparse narrow
    /// projections (e.g. 2 of 16 Parquet columns) from amplifying S3 transfer by `> 2×` across
    /// unprojected columns while still coalescing dense multi-column scans and nearby page clusters.
    pub unconditional_gap: u64,
}

impl CoalesceConfig {
    /// Creates a `CoalesceConfig` with explicit `distance` and `max_size` (`unconditional_gap = distance`).
    #[must_use]
    pub const fn new(distance: u64, max_size: u64) -> Self {
        Self {
            distance,
            max_size,
            unconditional_gap: distance,
        }
    }

    /// Overrides [`Self::unconditional_gap`] (clamped to `self.distance`).
    #[must_use]
    pub const fn with_unconditional_gap(mut self, unconditional_gap: u64) -> Self {
        self.unconditional_gap = if unconditional_gap < self.distance {
            unconditional_gap
        } else {
            self.distance
        };
        self
    }

    /// Preset for in-memory / `mmap` (`distance = 0`, `max_size = 64 KiB`).
    #[must_use]
    pub const fn in_memory() -> Self {
        Self::new(0, 64 * 1024)
    }

    /// Preset for random / point-probe drivers (`distance = 32 KiB`, `max_size = 2 MiB`):
    /// merges adjacent pages within a localized hit cluster without bridging across skipped cold zones!
    #[must_use]
    pub const fn point_probe() -> Self {
        Self::new(32 * 1024, 2 << 20)
    }

    /// Preset for local NVMe SSD (`distance = 16 KiB`, `max_size = 2 MiB`,
    /// `unconditional_gap = 4 KiB` with per-gap read-amplification guard).
    #[must_use]
    pub const fn nvme() -> Self {
        Self::new(16 * 1024, 2 << 20).with_unconditional_gap(4 * 1024)
    }

    /// Preset for high-TTFB cloud object stores (`distance = 1 MiB`, `max_size = 16 MiB`,
    /// `unconditional_gap = 128 KiB` with `<= 2×` read-amplification guard above `128 KiB`).
    #[must_use]
    pub const fn object_store() -> Self {
        Self::new(1 << 20, 16 << 20).with_unconditional_gap(128 * 1024)
    }

    /// Alias matching `object_store()` for callers naming it `object_storage()`.
    #[must_use]
    pub const fn object_storage() -> Self {
        Self::object_store()
    }
}
