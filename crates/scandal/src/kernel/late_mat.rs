// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Pure sans-IO adaptive 1-RTT vs. 2-RTT late-materialization cost-model gate.
//!
//! Compares the expected bandwidth time saved by waiting for filter evaluation before reading
//! payload columns (`expected_saved_bytes / bandwidth`) against the round-trip latency penalty of
//! issuing a second dependent I/O wave (`rtt_ns`).
//!
//! Zero syscalls, zero `Instant::now()`: operates purely on explicit [`ObjectLatencyProfile`]
//! hints (or explicit `now_ns: u64` completion samples), payload byte sizes, and per-scan
//! [`crate::morsel::ConjunctEwmaTable`] selectivity observations.

use crate::kernel::CoalesceConfig;

/// Storage latency & per-stream throughput profile for sans-IO cost modeling (`ObjectSpec`).
///
/// Purely declarative (`0` syscalls, `0` wall-clock queries): callers either select a hardware
/// preset ([`Self::in_memory`], [`Self::nvme`], [`Self::object_store`]) or attach custom
/// `(rtt_ns, bandwidth_bytes_per_sec)` hints.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct ObjectLatencyProfile {
    /// Expected first-byte round-trip latency (`TTFB`) of a dependent I/O wave in nanoseconds.
    pub rtt_ns: u64,
    /// Expected per-stream transfer bandwidth in bytes per second.
    pub bandwidth_bytes_per_sec: u64,
}

impl ObjectLatencyProfile {
    /// Bytes one stream can transfer during a dependent read's latency.
    #[must_use]
    pub const fn round_trip_bytes(self) -> u64 {
        self.breakeven_bytes()
    }

    /// Default cloud object-store (`S3` / `GCS` / `ADLS`) TTFB (`30 ms`).
    pub const DEFAULT_OBJECT_STORE_RTT_NS: u64 = 30_000_000;
    /// Default cloud object-store per-stream bandwidth (`100 MiB/s`).
    pub const DEFAULT_OBJECT_STORE_BW_BPS: u64 = 100 * 1024 * 1024;

    /// Default local NVMe SSD `pread` latency (`50 µs`).
    pub const DEFAULT_NVME_RTT_NS: u64 = 50_000;
    /// Default local NVMe SSD per-stream bandwidth (`3 GiB/s`).
    pub const DEFAULT_NVME_BW_BPS: u64 = 3 * 1024 * 1024 * 1024;

    /// Constructs an explicit `(rtt_ns, bandwidth_bytes_per_sec)` profile.
    #[must_use]
    pub const fn new(rtt_ns: u64, bandwidth_bytes_per_sec: u64) -> Self {
        Self {
            rtt_ns,
            bandwidth_bytes_per_sec,
        }
    }

    /// Zero-latency in-memory / `mmap` profile (`rtt_ns = 0`, always favors 2-phase late materialization).
    #[must_use]
    pub const fn in_memory() -> Self {
        Self::new(0, u64::MAX)
    }

    /// Preset for local NVMe SSD (`50 µs` RTT, `3 GiB/s` bandwidth).
    #[must_use]
    pub const fn nvme() -> Self {
        Self::new(Self::DEFAULT_NVME_RTT_NS, Self::DEFAULT_NVME_BW_BPS)
    }

    /// Preset for high-TTFB cloud object storage (`30 ms` RTT, `100 MiB/s` bandwidth).
    #[must_use]
    pub const fn object_store() -> Self {
        Self::new(
            Self::DEFAULT_OBJECT_STORE_RTT_NS,
            Self::DEFAULT_OBJECT_STORE_BW_BPS,
        )
    }

    /// Round-trip latency at or above which storage counts as remote/high-latency (`1 ms`): far
    /// above local NVMe (`50 µs`), far below any cloud object store.
    pub const HIGH_LATENCY_RTT_NS: u64 = 1_000_000;

    /// Whether this profile describes remote, high-latency storage (cloud object store) rather
    /// than local disk or memory.
    #[must_use]
    pub const fn is_high_latency(&self) -> bool {
        self.rtt_ns >= Self::HIGH_LATENCY_RTT_NS
    }

    /// Infers a conservative [`ObjectLatencyProfile`] from an optional [`CoalesceConfig`] when no
    /// explicit latency profile was attached to an [`crate::io::ObjectSpec`]:
    /// - `max_gap_bytes >= 256 KiB` (cloud object store presets) -> [`Self::object_store()`] (`30 ms`, `100 MiB/s`)
    /// - `0 < max_gap_bytes < 256 KiB` (NVMe / point-probe presets) -> [`Self::nvme()`] (`50 µs`, `3 GiB/s`)
    /// - `None` or `max_gap_bytes == 0` (in-memory / custom test mocks) -> [`Self::in_memory()`] (`0 ns`)
    #[must_use]
    pub const fn infer_from_coalesce(coalesce: Option<CoalesceConfig>) -> Self {
        match coalesce {
            Some(cfg) if cfg.max_gap_bytes >= 256 * 1024 => Self::object_store(),
            Some(cfg) if cfg.max_gap_bytes > 0 => Self::nvme(),
            _ => Self::in_memory(),
        }
    }

    /// Derives an observed [`ObjectLatencyProfile`] from explicit sans-IO `now_ns: u64` timestamps
    /// (`dispatch_ns` -> `first_byte_ns` -> `complete_ns` over `bytes_transferred`), falling back
    /// to `fallback` when timestamps are degenerate.
    #[must_use]
    pub const fn from_timestamps_ns(
        dispatch_ns: u64,
        first_byte_ns: u64,
        complete_ns: u64,
        bytes_transferred: u64,
        fallback: Self,
    ) -> Self {
        let rtt_ns = first_byte_ns.saturating_sub(dispatch_ns);
        let xfer_ns = complete_ns.saturating_sub(first_byte_ns);
        let bw = if xfer_ns > 0 && bytes_transferred > 0 {
            let scaled = (bytes_transferred as u128).saturating_mul(1_000_000_000);
            let bps = scaled / (xfer_ns as u128);
            if bps > (u64::MAX as u128) {
                u64::MAX
            } else {
                bps as u64
            }
        } else {
            fallback.bandwidth_bytes_per_sec
        };
        Self {
            rtt_ns,
            bandwidth_bytes_per_sec: bw,
        }
    }

    /// Break-even byte threshold (`rtt_ns * bandwidth_bytes_per_sec / 1e9`): reading fewer extra
    /// bytes than this in Wave 1 is strictly faster than waiting a second round-trip!
    #[inline]
    #[must_use]
    pub const fn breakeven_bytes(self) -> u64 {
        if self.rtt_ns == 0 || self.bandwidth_bytes_per_sec == 0 {
            return 0;
        }
        let prod = (self.rtt_ns as u128).saturating_mul(self.bandwidth_bytes_per_sec as u128);
        let bytes = prod / 1_000_000_000;
        if bytes > (u64::MAX as u128) {
            u64::MAX
        } else {
            bytes as u64
        }
    }
}

/// Policy mode for scheduling filter vs. projected payload reads across morsels.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Hash)]
pub enum LateMaterializationMode {
    /// Sans-IO cost-model gate: fuses filter + payload reads into a single 1-RTT `IoIntent::Fetch`
    /// wave when `expected_saved_bytes / bandwidth < rtt_penalty`, and stays in 2-RTT late
    /// materialization when selective filters + large payloads (or low-RTT NVMe) make 2-RTT win.
    #[default]
    Adaptive,
    /// Always use 2-phase late materialization (wait for filter evaluation before fetching payload
    /// columns, guaranteeing zero payload I/O on filtered-out morsels).
    AlwaysLate,
    /// Always fuse filter and payload column reads into a single 1-RTT wave when supported.
    AlwaysFuseSingleRtt,
}

/// Decision emitted by [`LateMatCostGate::evaluate`] for a single morsel.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum LateMatDecision {
    /// Fuse filter + payload reads into a single 1-RTT `IoIntent::Fetch` wave, then evaluate
    /// filters before decoding payload columns.
    FuseSingleRtt {
        expected_saved_bytes: u64,
        expected_saved_ns: u64,
        rtt_penalty_ns: u64,
    },
    /// Stay in 2-phase late materialization (fetch & evaluate filter columns first; skip payload
    /// I/O entirely on 0-match morsels and narrow row ranges on selective matches).
    DeferTwoRtt {
        expected_saved_bytes: u64,
        expected_saved_ns: u64,
        rtt_penalty_ns: u64,
    },
}

impl LateMatDecision {
    /// Returns `true` iff this decision fuses filter + payload reads into 1 RTT.
    #[inline]
    #[must_use]
    pub const fn should_fuse(self) -> bool {
        matches!(self, Self::FuseSingleRtt { .. })
    }
}

/// Configurable sans-IO cost-model gate governing 1-RTT fusion vs. 2-RTT late materialization.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct LateMatCostGate {
    /// Scheduling policy (`Adaptive` by default).
    pub mode: LateMaterializationMode,
    /// Minimum object `rtt_ns` required before `Adaptive` considers latency-driven 1-RTT fusion
    /// (`1 ms` default). Below this RTT (excluding zero-RTT in-memory profiles), `Adaptive` stays
    /// in 2-phase late materialization unless observed row selectivity reaches
    /// [`Self::HIGH_SELECTIVITY_NVME_FUSION_PPM`].
    pub min_rtt_ns_for_fusion: u64,
    /// Conservative prior row selectivity (`0..=1_000_000` ppm) assumed on cold morsels before
    /// per-scan EWMA has observed any filter evaluations (`10,000` ppm = `1.0%` selectivity
    /// default: small payloads fuse immediately from Morsel 0 on high-RTT S3, while multi-MiB
    /// payloads on selective scans stay 2-RTT from Morsel 0 with zero wasted payload I/O!).
    pub cold_prior_selectivity_ppm: u64,
    /// Maximum pipelined morsel degree (`1..=64`) across which a single dependent wave's `rtt_ns`
    /// is amortized when multiple morsels share link bandwidth (`8` default).
    pub max_wave_amortization_ways: u64,
    /// Hard per-morsel payload byte cap above which `Adaptive` will not speculatively fuse into
    /// Wave 1 (`8 MiB` default, protecting `SegmentBudget` from wide multi-column blowup).
    pub max_fused_payload_bytes: u64,
}

impl Default for LateMatCostGate {
    fn default() -> Self {
        Self::new()
    }
}

impl LateMatCostGate {
    /// Default minimum object RTT (`1 ms` = `1_000_000 ns`) required for adaptive 1-RTT fusion.
    pub const DEFAULT_MIN_RTT_NS_FOR_FUSION: u64 = 1_000_000;
    /// Per-wave scheduling, `RowSet` clipping, and decode round-trip overhead (~75 µs) on local NVMe.
    pub const NVME_WAVE_OVERHEAD_NS: u64 = 75_000;
    /// Ultra-selective threshold (`1.0%` = `10,000` ppm) below which sequential short-circuiting
    /// is always preserved even on low-RTT NVMe.
    pub const ULTRA_SELECTIVE_PPM: u64 = 10_000;
    /// High-selectivity threshold (`85.0%` = `850,000` ppm) at or above which `Adaptive` fuses
    /// filter + payload reads into Wave 1 even on sub-millisecond local NVMe (`0 < rtt_ns < min_rtt_ns_for_fusion`),
    /// avoiding 0%-byte-saving Wave-2 round-trips and cross-column coalescing splits on >=85% scans.
    pub const HIGH_SELECTIVITY_NVME_FUSION_PPM: u64 = 850_000;
    /// Default cold prior selectivity (`1.0%` = `10,000` ppm) before EWMA warms up.
    pub const DEFAULT_COLD_PRIOR_SELECTIVITY_PPM: u64 = 10_000;
    /// Default cap (`8` morsels) on pipelined wave RTT amortization.
    pub const DEFAULT_MAX_WAVE_AMORTIZATION_WAYS: u64 = 8;
    /// Default per-morsel payload byte cap (`8 MiB`) for adaptive 1-RTT fusion.
    pub const DEFAULT_MAX_FUSED_PAYLOAD_BYTES: u64 = 8 * 1024 * 1024;
    /// Fixed-point scale (`10^18`) for exact chunk-level skip decay `(1 - s)^rows_c`.
    const SKIP_FIXED_SCALE: u128 = 1_000_000_000_000_000_000;
    /// Conversion factor from parts-per-million (`10^6`) to `SKIP_FIXED_SCALE` (`10^18`).
    const SKIP_PPM_TO_FIXED: u128 = 1_000_000_000_000;

    /// Constructs the default [`LateMatCostGate`] (`Adaptive`, `1 ms` min RTT, `1.0%` cold prior,
    /// `8`-way max wave amortization, `8 MiB` max fused payload per morsel).
    #[must_use]
    pub const fn new() -> Self {
        Self {
            mode: LateMaterializationMode::Adaptive,
            min_rtt_ns_for_fusion: Self::DEFAULT_MIN_RTT_NS_FOR_FUSION,
            cold_prior_selectivity_ppm: Self::DEFAULT_COLD_PRIOR_SELECTIVITY_PPM,
            max_wave_amortization_ways: Self::DEFAULT_MAX_WAVE_AMORTIZATION_WAYS,
            max_fused_payload_bytes: Self::DEFAULT_MAX_FUSED_PAYLOAD_BYTES,
        }
    }

    /// Constructs a gate with an explicit [`LateMaterializationMode`].
    #[must_use]
    pub const fn with_mode(mut self, mode: LateMaterializationMode) -> Self {
        self.mode = mode;
        self
    }

    /// Returns `true` when sequential short-circuiting on low-RTT NVMe is cost-effective:
    /// either the filter is ultra-selective (`< 1%`) or the estimated bytes saved divided by
    /// NVMe bandwidth exceeds the per-wave scheduling/clipping overhead (`NVME_WAVE_OVERHEAD_NS`).
    #[must_use]
    pub const fn should_short_circuit_nvme(
        &self,
        profile: &ObjectLatencyProfile,
        remaining_bytes: u64,
        row_selectivity_ppm: u64,
    ) -> bool {
        if row_selectivity_ppm < Self::ULTRA_SELECTIVE_PPM {
            return true;
        }
        let bw = if profile.bandwidth_bytes_per_sec == 0 {
            1
        } else {
            profile.bandwidth_bytes_per_sec
        };
        let skip_ppm = 1_000_000u64.saturating_sub(row_selectivity_ppm);
        let saved_bytes = remaining_bytes.saturating_mul(skip_ppm) / 1_000_000;
        let saved_ns = saved_bytes.saturating_mul(1_000_000_000) / bw;
        saved_ns >= Self::NVME_WAVE_OVERHEAD_NS
    }

    /// Chunk-granularity NVMe short-circuit check: compares bandwidth time saved across declared
    /// `(rows_c, bytes_c)` chunks against [`Self::NVME_WAVE_OVERHEAD_NS`], without a 64-row clamp
    /// or fixed bytes-per-row guess.
    #[must_use]
    pub const fn should_short_circuit_nvme_for_chunks(
        &self,
        profile: &ObjectLatencyProfile,
        chunks: &[(u64, u64)],
        row_selectivity_ppm: u64,
    ) -> bool {
        if row_selectivity_ppm < Self::ULTRA_SELECTIVE_PPM {
            return true;
        }
        let bw = if profile.bandwidth_bytes_per_sec == 0 {
            1
        } else {
            profile.bandwidth_bytes_per_sec
        };
        let saved_bytes = Self::expected_saved_bytes(chunks, row_selectivity_ppm);
        let saved_ns = (saved_bytes as u128).saturating_mul(1_000_000_000) / (bw as u128);
        saved_ns >= (Self::NVME_WAVE_OVERHEAD_NS as u128)
    }

    /// Overrides [`Self::min_rtt_ns_for_fusion`].
    #[must_use]
    pub const fn with_min_rtt_ns_for_fusion(mut self, min_rtt_ns: u64) -> Self {
        self.min_rtt_ns_for_fusion = min_rtt_ns;
        self
    }

    /// Overrides [`Self::cold_prior_selectivity_ppm`] (clamped to `0..=1_000_000`).
    #[must_use]
    pub const fn with_cold_prior_selectivity_ppm(mut self, ppm: u64) -> Self {
        self.cold_prior_selectivity_ppm = if ppm > 1_000_000 { 1_000_000 } else { ppm };
        self
    }

    /// Overrides [`Self::max_wave_amortization_ways`] (clamped to `>= 1`).
    #[must_use]
    pub const fn with_max_wave_amortization_ways(mut self, ways: u64) -> Self {
        self.max_wave_amortization_ways = if ways == 0 { 1 } else { ways };
        self
    }

    /// Overrides [`Self::max_fused_payload_bytes`].
    #[must_use]
    pub const fn with_max_fused_payload_bytes(mut self, max_bytes: u64) -> Self {
        self.max_fused_payload_bytes = max_bytes;
        self
    }

    /// Combines independent per-conjunct EWMA pass-rates (`0..=1_000_000` ppm) into a joint
    /// morsel row-selectivity estimate in parts-per-million (`\prod_i sel_i`):
    /// - When NO conjunct has been observed yet (`[None, ...]`, cold Morsel 0), returns
    ///   `cold_prior_selectivity_ppm` directly (e.g. `1.0%` joint selectivity, NOT `0.01^3`!).
    /// - Once at least one conjunct has been observed, multiplies observed pass-rates together and
    ///   substitutes a conservative `50.0%` (`500,000` ppm) neutral prior for any not-yet-evaluated
    ///   conjunct so a single `100%` conjunct doesn't prematurely pretend a 3-conjunct filter is
    ///   `100%` selective while also avoiding `0.01^k` geometric collapse!
    #[must_use]
    pub fn combined_selectivity_ppm(&self, observed_conjunct_ppms: &[Option<u64>]) -> u64 {
        if observed_conjunct_ppms.is_empty() {
            return 1_000_000;
        }
        let prior = self.cold_prior_selectivity_ppm.min(1_000_000);
        if observed_conjunct_ppms.iter().all(Option::is_none) {
            return prior;
        }
        let unobserved_conjunct_prior = prior.max(500_000);
        let mut joint_ppm: u128 = 1_000_000;
        for &opt in observed_conjunct_ppms {
            let ppm = opt.unwrap_or(unobserved_conjunct_prior);
            let clamped = u128::from(ppm.min(1_000_000));
            // Round up slightly (`+ 999_999`) before dividing so small non-zero selectivities
            // (e.g. `1 ppm * 500_000 ppm`) don't spuriously underflow to `0` unless a conjunct
            // actually observed `0` surviving rows!
            joint_ppm = if clamped == 0 {
                0
            } else {
                joint_ppm.saturating_mul(clamped).saturating_add(999_999) / 1_000_000
            };
        }
        u64::try_from(joint_ppm.min(1_000_000)).unwrap_or(1_000_000)
    }

    /// Estimates the morsel-level payload skip probability in `[0..=1_000_000]` ppm from row
    /// selectivity `row_selectivity_ppm` and `morsel_rows`, accounting for segment/page granularity:
    ///
    /// - In columnar formats (Vortex `FlatLayout` segments, Parquet column chunks), if *any* row in
    ///   a `morsel_rows` block passes the filter, the payload segment for that morsel must still be
    ///   fetched (`P(0 surviving rows) = (1 - s)^N`).
    /// - Even with sub-morsel page skipping (e.g. `~512–1024` rows per sub-range / page cluster),
    ///   once `s * page_rows >= 1`, virtually every page has at least 1 hit and 2-RTT saves ~0 bytes!
    /// - We model effective skip probability cleanly with integer binomial decay over a
    ///   conservative effective block of `eff_rows = morsel_rows.clamp(1, 64)`:
    ///   - At `s = 0%`: `skip = 100%` (`expected_saved_bytes = payload_bytes`).
    ///   - At `s = 0.5%` (`5,000 ppm`, `eff_rows = 64`): `(0.995)^64 ≈ 72.5%` skip -> large payloads
    ///     save most of their bytes and stay 2-RTT!
    ///   - At `s = 1.0%` (`10,000 ppm`, `eff_rows = 64`): `(0.99)^64 ≈ 52.6%` skip -> large payloads
    ///     stay 2-RTT while tiny payloads (`< breakeven`) fuse into 1-RTT!
    ///   - At `s = 15%` (`150,000 ppm`, `eff_rows = 64`): `(0.85)^64 ≈ 0.003%` skip -> moderate
    ///     selectivity knows the morsel payload will almost certainly be read anyway, collapsing
    ///     to **1-RTT** on high-RTT S3!
    #[must_use]
    pub const fn expected_morsel_skip_ppm(row_selectivity_ppm: u64, morsel_rows: u64) -> u64 {
        let s = if row_selectivity_ppm > 1_000_000 {
            1_000_000
        } else {
            row_selectivity_ppm
        };
        if s == 0 {
            return 1_000_000;
        }
        if s >= 1_000_000 {
            return 0;
        }
        let eff_rows = if morsel_rows == 0 {
            1
        } else if morsel_rows > 64 {
            64
        } else {
            morsel_rows
        };
        // Fast exponentiation by squaring in fixed-point `[0..=1_000_000]` ppm (`base = 1 - s`).
        let mut base: u128 = 1_000_000 - (s as u128);
        let mut acc: u128 = 1_000_000;
        let mut exp = eff_rows;
        while exp > 0 {
            if (exp & 1) == 1 {
                acc = (acc * base) / 1_000_000;
            }
            exp >>= 1;
            if exp > 0 {
                base = (base * base) / 1_000_000;
            }
        }
        acc as u64
    }

    /// Returns `true` when `Adaptive` mode can never fuse on `profile` regardless of selectivity
    /// (`rtt_ns == 0` in-memory profiles when `min_rtt_ns_for_fusion > 0`).
    #[inline]
    #[must_use]
    pub const fn can_consider_adaptive_fusion(&self, profile: ObjectLatencyProfile) -> bool {
        profile.rtt_ns >= self.min_rtt_ns_for_fusion || profile.rtt_ns > 0
    }

    /// Allow one projected range to ride two contiguous filter reads on local
    /// storage. Charge the entire optional wave against the same half-window
    /// as filter read-ahead. The default cold prior and sparse scans defer.
    pub(crate) fn allows_payload_bridge(
        &self,
        profile: ObjectLatencyProfile,
        row_sel_ppm: u64,
        extra_bytes: u64,
        pipelined_morsels: u64,
        headroom_bytes: u64,
    ) -> bool {
        self.mode == LateMaterializationMode::Adaptive
            && profile.rtt_ns > 0
            && !profile.is_high_latency()
            && row_sel_ppm > Self::ULTRA_SELECTIVE_PPM
            && extra_bytes <= self.max_fused_payload_bytes
            && extra_bytes.saturating_mul(pipelined_morsels.max(1)) <= headroom_bytes / 2
    }

    /// Returns `true` when Wave 1 should eagerly coalesce remaining filter-column reads
    /// (`extra_filter_dedup`) alongside Step 0, even when payload columns defer (`DeferTwoRtt`)
    /// or on low-RTT NVMe storage.
    #[must_use]
    pub const fn should_fuse_filter_reads(
        &self,
        step_sel_ppm: u64,
        next_is_rowgroup_granular: bool,
        filter_extra_bytes: u64,
        pipelined_morsels: usize,
        prefetch_headroom_bytes: u64,
    ) -> bool {
        if filter_extra_bytes == 0 {
            return false;
        }
        let ways = if pipelined_morsels == 0 {
            1
        } else {
            pipelined_morsels as u64
        };
        if filter_extra_bytes.saturating_mul(ways) > prefetch_headroom_bytes / 2 {
            return false;
        }
        let min_sel_ppm = if next_is_rowgroup_granular {
            1_000
        } else {
            20_000
        };
        step_sel_ppm >= min_sel_ppm
    }

    /// Evaluates the sans-IO cost gate for a single morsel (`pipelined_morsels = 1`).
    #[inline]
    #[must_use]
    pub const fn evaluate(
        &self,
        profile: ObjectLatencyProfile,
        payload_bytes: u64,
        morsel_rows: u64,
        row_selectivity_ppm: u64,
        available_headroom_bytes: u64,
    ) -> LateMatDecision {
        self.evaluate_pipelined(
            profile,
            payload_bytes,
            morsel_rows,
            row_selectivity_ppm,
            available_headroom_bytes,
            1,
        )
    }

    /// Computes `(1 - s)^chunk_rows` in 18-digit fixed-point (`[0..=SKIP_FIXED_SCALE]`) using
    /// exponentiation by squaring, with no 64-row clamp.
    #[inline]
    const fn chunk_skip_prob_fixed(row_selectivity_ppm: u64, chunk_rows: u64) -> u128 {
        if chunk_rows == 0 {
            return Self::SKIP_FIXED_SCALE;
        }
        let s = if row_selectivity_ppm > 1_000_000 {
            1_000_000
        } else {
            row_selectivity_ppm
        };
        if s == 0 {
            return Self::SKIP_FIXED_SCALE;
        }
        if s >= 1_000_000 {
            return 0;
        }
        let mut base: u128 = (1_000_000 - (s as u128)) * Self::SKIP_PPM_TO_FIXED;
        let mut acc: u128 = Self::SKIP_FIXED_SCALE;
        let mut exp = chunk_rows;
        while exp > 0 {
            if (exp & 1) == 1 {
                acc = (acc * base + (Self::SKIP_FIXED_SCALE / 2)) / Self::SKIP_FIXED_SCALE;
                if acc == 0 {
                    return 0;
                }
            }
            exp >>= 1;
            if exp > 0 {
                base = (base * base + (Self::SKIP_FIXED_SCALE / 2)) / Self::SKIP_FIXED_SCALE;
                if base == 0 {
                    return 0;
                }
            }
        }
        acc
    }

    /// Computes expected payload bytes saved by 2-RTT late materialization across declared
    /// physical chunks `chunks: &[(rows_c, bytes_c)]`:
    ///
    /// `Σ bytes_c * (1 - s)^rows_c`
    ///
    /// where `s = row_selectivity_ppm / 1_000_000`. Uses exact 18-digit fixed-point exponentiation
    /// by squaring without a 64-row clamp or fixed bytes-per-row guess.
    #[must_use]
    pub const fn expected_saved_bytes(chunks: &[(u64, u64)], row_selectivity_ppm: u64) -> u64 {
        let mut total_whole: u64 = 0;
        let mut total_frac: u128 = 0;
        let mut i = 0;
        while i < chunks.len() {
            let (rows_c, bytes_c) = chunks[i];
            i += 1;
            if bytes_c == 0 {
                continue;
            }
            let skip_fixed = Self::chunk_skip_prob_fixed(row_selectivity_ppm, rows_c);
            if skip_fixed == 0 {
                continue;
            }
            let prod = (bytes_c as u128) * skip_fixed;
            total_whole = total_whole.saturating_add((prod / Self::SKIP_FIXED_SCALE) as u64);
            total_frac += prod % Self::SKIP_FIXED_SCALE;
            if total_frac >= Self::SKIP_FIXED_SCALE {
                total_whole = total_whole.saturating_add(1);
                total_frac -= Self::SKIP_FIXED_SCALE;
            }
        }
        if total_frac >= Self::SKIP_FIXED_SCALE / 2 {
            total_whole = total_whole.saturating_add(1);
        }
        total_whole
    }

    /// Evaluates the sans-IO cost gate across declared physical payload chunks
    /// `chunks: &[(rows_c, bytes_c)]`, using [`Self::expected_saved_bytes`] instead of the
    /// clamped 64-row model.
    #[must_use]
    pub const fn decide_for_chunks(
        &self,
        profile: ObjectLatencyProfile,
        chunks: &[(u64, u64)],
        row_selectivity_ppm: u64,
        available_headroom_bytes: u64,
        pipelined_morsels: u64,
    ) -> LateMatDecision {
        let mut payload_bytes: u64 = 0;
        let mut i = 0;
        while i < chunks.len() {
            payload_bytes = payload_bytes.saturating_add(chunks[i].1);
            i += 1;
        }
        let expected_saved_bytes = Self::expected_saved_bytes(chunks, row_selectivity_ppm);
        self.decide_with_saved_bytes(
            profile,
            payload_bytes,
            expected_saved_bytes,
            row_selectivity_ppm,
            available_headroom_bytes,
            pipelined_morsels,
        )
    }

    /// Evaluates the sans-IO cost gate for a morsel inside a pipelined wave of
    /// `pipelined_morsels` concurrent morsels sharing the object's transfer bandwidth.
    ///
    /// When `W = pipelined_morsels.clamp(1, max_wave_amortization_ways)` morsels pipeline
    /// together, a dependent Wave-2 round-trip (`profile.rtt_ns`) is amortized across the `W`
    /// morsels (`effective_rtt_ns = rtt_ns / W`), whereas `expected_saved_bytes` is paid on every
    /// morsel:
    /// - Small payloads (`<= ~512 KiB` on `30 ms / 100 MiB/s` S3) fuse into **1-RTT** immediately
    ///   even on `8`-way multi-morsel waves and cold Morsel 0 (`1.0%` prior)!
    /// - Moderate selectivity (`>= 15–20%`) collapses `expected_saved_bytes -> ~0`, fusing even
    ///   multi-MiB payloads into **1-RTT** across multi-morsel waves!
    /// - Highly selective queries (`<= 1%`) with large payloads (`>= 1.5 MiB` per morsel) keep
    ///   `expected_saved_ns >= effective_rtt_ns` across multi-morsel waves, staying **2-RTT** with
    ///   zero wasted payload I/O on filtered-out morsels!
    #[must_use]
    pub const fn evaluate_pipelined(
        &self,
        profile: ObjectLatencyProfile,
        payload_bytes: u64,
        morsel_rows: u64,
        row_selectivity_ppm: u64,
        available_headroom_bytes: u64,
        pipelined_morsels: u64,
    ) -> LateMatDecision {
        let skip_ppm = Self::expected_morsel_skip_ppm(row_selectivity_ppm, morsel_rows);
        let expected_saved_bytes =
            ((payload_bytes as u128) * (skip_ppm as u128) / 1_000_000) as u64;
        self.decide_with_saved_bytes(
            profile,
            payload_bytes,
            expected_saved_bytes,
            row_selectivity_ppm,
            available_headroom_bytes,
            pipelined_morsels,
        )
    }

    const fn decide_with_saved_bytes(
        &self,
        profile: ObjectLatencyProfile,
        payload_bytes: u64,
        expected_saved_bytes: u64,
        row_selectivity_ppm: u64,
        available_headroom_bytes: u64,
        pipelined_morsels: u64,
    ) -> LateMatDecision {
        let expected_saved_ns = if profile.bandwidth_bytes_per_sec == 0 {
            u64::MAX
        } else {
            let ns = (expected_saved_bytes as u128).saturating_mul(1_000_000_000)
                / (profile.bandwidth_bytes_per_sec as u128);
            if ns > (u64::MAX as u128) {
                u64::MAX
            } else {
                ns as u64
            }
        };
        let max_ways = if self.max_wave_amortization_ways == 0 {
            1
        } else {
            self.max_wave_amortization_ways
        };
        let ways = if pipelined_morsels <= 1 {
            1
        } else if pipelined_morsels > max_ways {
            max_ways
        } else {
            pipelined_morsels
        };
        let rtt_penalty_ns = profile.rtt_ns / ways;

        match self.mode {
            LateMaterializationMode::AlwaysLate => LateMatDecision::DeferTwoRtt {
                expected_saved_bytes,
                expected_saved_ns,
                rtt_penalty_ns,
            },
            LateMaterializationMode::AlwaysFuseSingleRtt => {
                if payload_bytes == 0 || payload_bytes > available_headroom_bytes {
                    LateMatDecision::DeferTwoRtt {
                        expected_saved_bytes,
                        expected_saved_ns,
                        rtt_penalty_ns,
                    }
                } else {
                    LateMatDecision::FuseSingleRtt {
                        expected_saved_bytes,
                        expected_saved_ns,
                        rtt_penalty_ns,
                    }
                }
            }
            LateMaterializationMode::Adaptive => {
                if payload_bytes == 0
                    || payload_bytes > self.max_fused_payload_bytes
                    || payload_bytes > available_headroom_bytes
                {
                    return LateMatDecision::DeferTwoRtt {
                        expected_saved_bytes,
                        expected_saved_ns,
                        rtt_penalty_ns,
                    };
                }
                if profile.rtt_ns < self.min_rtt_ns_for_fusion {
                    if profile.rtt_ns > 0
                        && row_selectivity_ppm >= Self::HIGH_SELECTIVITY_NVME_FUSION_PPM
                    {
                        return LateMatDecision::FuseSingleRtt {
                            expected_saved_bytes,
                            expected_saved_ns,
                            rtt_penalty_ns,
                        };
                    }
                    return LateMatDecision::DeferTwoRtt {
                        expected_saved_bytes,
                        expected_saved_ns,
                        rtt_penalty_ns,
                    };
                }

                // Core sans-IO cost comparison:
                // Fuse into 1-RTT whenever `expected_saved_bytes / bandwidth < rtt_penalty`!
                if expected_saved_ns < rtt_penalty_ns {
                    LateMatDecision::FuseSingleRtt {
                        expected_saved_bytes,
                        expected_saved_ns,
                        rtt_penalty_ns,
                    }
                } else {
                    LateMatDecision::DeferTwoRtt {
                        expected_saved_bytes,
                        expected_saved_ns,
                        rtt_penalty_ns,
                    }
                }
            }
        }
    }

    /// Evaluates whether unresolved `Plan::List` / `ListView` `elements` reads (`elem_bytes`)
    /// should be speculatively prefetched alongside Wave-1 `offsets` (+ `validity`/`sizes`) to
    /// collapse `offsets -> elements` from 2 RTTs (or $d + 1$ RTTs for nested lists) down to 1 RTT.
    ///
    /// - When `single_segment_elements == true` or `live_rows_len >= list_row_count`, waiting for
    ///   `offsets` saves `0` bytes (`skip_ppm = 0`), so high-RTT scans fuse immediately into 1 RTT
    ///   (subject to `max_fused_payload_bytes` and `available_headroom_bytes`).
    /// - When `live_rows_len < list_row_count` across multi-segment `elements`, the expected bytes
    ///   saved by waiting for `offsets` is proportional to `1 - live_rows_len / list_row_count`.
    ///   If `expected_saved_bytes / bandwidth < rtt_penalty`, speculative Wave-1 prefetch wins;
    ///   otherwise 2-RTT `offsets -> elements` saves bandwidth on large dead element payloads.
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub const fn evaluate_list_elements_prefetch(
        &self,
        profile: ObjectLatencyProfile,
        elem_bytes: u64,
        live_rows_len: u64,
        list_row_count: u64,
        single_segment_elements: bool,
        available_headroom_bytes: u64,
        pipelined_morsels: u64,
    ) -> LateMatDecision {
        let skip_ppm: u64 =
            if single_segment_elements || list_row_count == 0 || live_rows_len >= list_row_count {
                0
            } else {
                let keep_ppm = ((live_rows_len as u128).saturating_mul(1_000_000)
                    / (list_row_count as u128)) as u64;
                1_000_000_u64.saturating_sub(keep_ppm)
            };
        let expected_saved_bytes =
            ((elem_bytes as u128).saturating_mul(skip_ppm as u128) / 1_000_000) as u64;
        let expected_saved_ns = if profile.bandwidth_bytes_per_sec == 0 {
            u64::MAX
        } else {
            let ns = (expected_saved_bytes as u128).saturating_mul(1_000_000_000)
                / (profile.bandwidth_bytes_per_sec as u128);
            if ns > (u64::MAX as u128) {
                u64::MAX
            } else {
                ns as u64
            }
        };
        let max_ways = if self.max_wave_amortization_ways == 0 {
            1
        } else {
            self.max_wave_amortization_ways
        };
        let ways = if pipelined_morsels <= 1 {
            1
        } else if pipelined_morsels > max_ways {
            max_ways
        } else {
            pipelined_morsels
        };
        let rtt_penalty_ns = profile.rtt_ns / ways;

        match self.mode {
            LateMaterializationMode::AlwaysLate => LateMatDecision::DeferTwoRtt {
                expected_saved_bytes,
                expected_saved_ns,
                rtt_penalty_ns,
            },
            LateMaterializationMode::AlwaysFuseSingleRtt => {
                if elem_bytes == 0 || live_rows_len == 0 || elem_bytes > available_headroom_bytes {
                    LateMatDecision::DeferTwoRtt {
                        expected_saved_bytes,
                        expected_saved_ns,
                        rtt_penalty_ns,
                    }
                } else {
                    LateMatDecision::FuseSingleRtt {
                        expected_saved_bytes,
                        expected_saved_ns,
                        rtt_penalty_ns,
                    }
                }
            }
            LateMaterializationMode::Adaptive => {
                if elem_bytes == 0
                    || live_rows_len == 0
                    || profile.rtt_ns < self.min_rtt_ns_for_fusion
                    || elem_bytes > self.max_fused_payload_bytes
                    || elem_bytes > available_headroom_bytes
                {
                    LateMatDecision::DeferTwoRtt {
                        expected_saved_bytes,
                        expected_saved_ns,
                        rtt_penalty_ns,
                    }
                } else if expected_saved_ns < rtt_penalty_ns {
                    LateMatDecision::FuseSingleRtt {
                        expected_saved_bytes,
                        expected_saved_ns,
                        rtt_penalty_ns,
                    }
                } else {
                    LateMatDecision::DeferTwoRtt {
                        expected_saved_bytes,
                        expected_saved_ns,
                        rtt_penalty_ns,
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn s3_30ms_fuses_moderate_selectivity_and_small_payload_but_defers_selective_large_payload() {
        let gate = LateMatCostGate::new();
        let s3 = ObjectLatencyProfile::object_store(); // 30 ms RTT, 100 MiB/s -> 3 MiB breakeven
        let nvme = ObjectLatencyProfile::nvme(); // 50 µs RTT, 3 GiB/s
        let mem = ObjectLatencyProfile::in_memory(); // 0 ns RTT
        let headroom = 64 * 1024 * 1024;

        // 1. Moderate selectivity (20% = 200,000 ppm) on 30 ms S3 with 2 MiB payload -> 1-RTT wins
        //    even across an 8-way pipelined morsel wave!
        let d_mod = gate.evaluate_pipelined(s3, 2 * 1024 * 1024, 8_192, 200_000, headroom, 8);
        assert!(
            d_mod.should_fuse(),
            "20% selectivity on 30 ms S3 must fuse into 1-RTT even at 8-way wave concurrency: {d_mod:?}"
        );

        // 2. Small payload (256 KiB) on 30 ms S3 on cold Morsel 0 (`None` EWMA -> 1.0% prior)
        //    even across an 8-way pipelined morsel wave -> 1-RTT wins immediately from Morsel 0!
        let cold_ppm = gate.combined_selectivity_ppm(&[None, None]);
        assert_eq!(cold_ppm, 10_000);
        let d_small = gate.evaluate_pipelined(s3, 256 * 1024, 8_192, cold_ppm, headroom, 8);
        assert!(
            d_small.should_fuse(),
            "256 KiB payload on 30 ms S3 must fuse from cold Morsel 0: {d_small:?}"
        );

        // 3. Highly selective request (1.0% = 10,000 ppm AND 0.1% = 1,000 ppm) with large 2 MiB
        //    payload across an 8-way pipelined wave on 30 ms S3 -> stays 2-RTT from Morsel 0!
        let d_sel_1pct = gate.evaluate_pipelined(s3, 2 * 1024 * 1024, 8_192, 10_000, headroom, 8);
        assert!(
            !d_sel_1pct.should_fuse(),
            "1% selective request with 2 MiB/morsel payload across 8-way S3 wave must stay 2-RTT: {d_sel_1pct:?}"
        );
        let d_sel_large = gate.evaluate(s3, 6 * 1024 * 1024, 8_192, 1_000, headroom);
        assert!(
            !d_sel_large.should_fuse(),
            "0.1% selective request with 6 MiB payload on 30 ms S3 must stay 2-RTT: {d_sel_large:?}"
        );

        // 4. Zero-match EWMA (`0 ppm`) with 6 MiB payload on 30 ms S3 -> 2-RTT wins (0 payload I/O)!
        let d_zero = gate.evaluate(s3, 6 * 1024 * 1024, 8_192, 0, headroom);
        assert!(!d_zero.should_fuse());

        // 5. Local NVMe (50 µs) stays 2-RTT on low/moderate selectivities (< 85%) and fuses into
        //    1-RTT at high selectivity (>= 85%, e.g. Q1 98.6% / Q13 98.9% where 2-phase saves 0 segments),
        //    while zero-RTT in-memory (0 ns) always stays 2-RTT!
        for &ppm in &[0_u64, 1_000, 10_000, 200_000, 500_000, 849_999] {
            for &bytes in &[4_096_u64, 256 * 1024, 4 * 1024 * 1024] {
                assert!(
                    !gate
                        .evaluate(nvme, bytes, 8_192, ppm, headroom)
                        .should_fuse(),
                    "NVMe must stay 2-RTT below 85% selectivity (ppm={ppm}, bytes={bytes})"
                );
            }
        }
        for &ppm in &[850_000_u64, 986_000, 999_000, 1_000_000] {
            for &bytes in &[4_096_u64, 256 * 1024, 4 * 1024 * 1024] {
                assert!(
                    gate.evaluate(nvme, bytes, 8_192, ppm, headroom)
                        .should_fuse(),
                    "NVMe must fuse into 1-RTT at >= 85% selectivity (ppm={ppm}, bytes={bytes})"
                );
            }
        }
        for &ppm in &[0_u64, 1_000, 10_000, 200_000, 500_000, 850_000, 999_000] {
            for &bytes in &[4_096_u64, 256 * 1024, 4 * 1024 * 1024] {
                assert!(
                    !gate
                        .evaluate(mem, bytes, 8_192, ppm, headroom)
                        .should_fuse(),
                    "in-memory must stay 2-RTT late-materialized (ppm={ppm}, bytes={bytes})"
                );
            }
        }
    }

    #[test]
    fn differential_cost_oracle_monotonicity_across_skewed_selectivities() {
        let gate = LateMatCostGate::new().with_max_fused_payload_bytes(64 * 1024 * 1024);
        let profile = ObjectLatencyProfile::object_store();
        let headroom = 128 * 1024 * 1024;
        // Skewed selectivities required by AGENTS.md #5: 0%, 0.1%, 50%, 99.9%, 100%.
        let selectivities = [0_u64, 1_000, 10_000, 150_000, 500_000, 999_000, 1_000_000];
        let payloads = [
            4 * 1024_u64,
            64 * 1024,
            512 * 1024,
            2 * 1024 * 1024,
            5 * 1024 * 1024,
            10 * 1024 * 1024,
            32 * 1024 * 1024,
        ];

        for &bytes in &payloads {
            let mut prev_saved = u64::MAX;
            let mut fused_seen = false;
            for &ppm in &selectivities {
                let decision = gate.evaluate(profile, bytes, 8_192, ppm, headroom);
                let (saved_bytes, saved_ns, rtt_ns) = match decision {
                    LateMatDecision::FuseSingleRtt {
                        expected_saved_bytes,
                        expected_saved_ns,
                        rtt_penalty_ns,
                    }
                    | LateMatDecision::DeferTwoRtt {
                        expected_saved_bytes,
                        expected_saved_ns,
                        rtt_penalty_ns,
                    } => (expected_saved_bytes, expected_saved_ns, rtt_penalty_ns),
                };

                // Brute-force f64 oracle check for `(1 - s)^64 * bytes / bw < rtt`.
                let s_f64 = (ppm as f64) / 1_000_000.0;
                let oracle_skip = (1.0 - s_f64).powi(64);
                let oracle_saved_bytes = (bytes as f64) * oracle_skip;
                let diff = (saved_bytes as f64 - oracle_saved_bytes).abs();
                assert!(
                    diff <= (bytes as f64) * 1e-4 + 2.0,
                    "fixed-point saved_bytes={saved_bytes} diverged from oracle={oracle_saved_bytes:.1} at ppm={ppm}, bytes={bytes}"
                );
                assert_eq!(decision.should_fuse(), saved_ns < rtt_ns);

                // Monotonicity: higher selectivity (more surviving rows) saves <= bytes in 2-RTT,
                // so once 1-RTT fusion wins at selectivity `s`, it must continue winning for all `s' >= s`!
                assert!(
                    saved_bytes <= prev_saved,
                    "expected_saved_bytes must decrease monotonically with selectivity"
                );
                if fused_seen {
                    assert!(
                        decision.should_fuse(),
                        "fusion decision must be monotone in selectivity (bytes={bytes}, ppm={ppm})"
                    );
                }
                fused_seen |= decision.should_fuse();
                prev_saved = saved_bytes;
            }
        }
    }

    #[test]
    fn explicit_timestamps_and_joint_selectivity_edge_cases() {
        let fb = ObjectLatencyProfile::nvme();
        // 30 ms TTFB (100ms -> 130ms), then 10 MiB transferred over 100 ms (130ms -> 230ms) = 100 MiB/s.
        let obs = ObjectLatencyProfile::from_timestamps_ns(
            100_000_000,
            130_000_000,
            230_000_000,
            10 * 1024 * 1024,
            fb,
        );
        assert_eq!(obs.rtt_ns, 30_000_000);
        assert_eq!(obs.bandwidth_bytes_per_sec, 100 * 1024 * 1024);
        assert_eq!(obs.breakeven_bytes(), 3 * 1024 * 1024);

        let gate = LateMatCostGate::new().with_cold_prior_selectivity_ppm(120_000);
        assert_eq!(gate.combined_selectivity_ppm(&[None, None]), 120_000);
        assert_eq!(
            gate.combined_selectivity_ppm(&[Some(500_000), None]),
            250_000
        );
        assert_eq!(
            gate.combined_selectivity_ppm(&[Some(500_000), Some(400_000)]),
            200_000
        );
        assert_eq!(gate.combined_selectivity_ppm(&[Some(500_000), Some(0)]), 0);
    }

    #[test]
    fn list_elements_prefetch_cost_gate_selectivities_and_boundaries() {
        let gate = LateMatCostGate::new();
        let s3 = ObjectLatencyProfile::object_store();
        let nvme = ObjectLatencyProfile::nvme();
        let mem = ObjectLatencyProfile::in_memory();
        let headroom = 64 * 1024 * 1024;

        // 1. NVMe & in-memory stay 2-phase (zero regression on local / S4 tests).
        assert!(
            !gate
                .evaluate_list_elements_prefetch(nvme, 256 * 1024, 1_000, 1_000, true, headroom, 1)
                .should_fuse()
        );
        assert!(
            !gate
                .evaluate_list_elements_prefetch(mem, 256 * 1024, 1_000, 1_000, true, headroom, 1)
                .should_fuse()
        );

        // 2. S3 unfiltered (100% live) or single-segment elements: 0 wasted bytes -> FuseSingleRtt!
        assert!(
            gate.evaluate_list_elements_prefetch(
                s3,
                4 * 1024 * 1024,
                10_000,
                10_000,
                false,
                headroom,
                1
            )
            .should_fuse()
        );
        assert!(
            gate.evaluate_list_elements_prefetch(
                s3,
                4 * 1024 * 1024,
                10,
                10_000,
                true,
                headroom,
                1
            )
            .should_fuse()
        );

        // 3. S3 selective (1% live) across multi-segment elements:
        //    - Small 400 KiB elements (< 3 MiB breakeven): FuseSingleRtt!
        //    - Large 7 MiB multi-segment elements (~6.93 MiB wasted > 3 MiB): DeferTwoRtt!
        //    - Giant 16 MiB elements (> 8 MiB max_fused_payload_bytes): DeferTwoRtt even at 100%!
        assert!(
            gate.evaluate_list_elements_prefetch(s3, 400 * 1024, 100, 10_000, false, headroom, 1)
                .should_fuse()
        );
        assert!(
            !gate
                .evaluate_list_elements_prefetch(
                    s3,
                    7 * 1024 * 1024,
                    100,
                    10_000,
                    false,
                    headroom,
                    1
                )
                .should_fuse()
        );
        assert!(
            !gate
                .evaluate_list_elements_prefetch(
                    s3,
                    16 * 1024 * 1024,
                    10_000,
                    10_000,
                    false,
                    headroom,
                    1
                )
                .should_fuse()
        );

        // 4. Explicit policy overrides + empty/headroom guards.
        assert!(
            !LateMatCostGate::new()
                .with_mode(LateMaterializationMode::AlwaysLate)
                .evaluate_list_elements_prefetch(s3, 64 * 1024, 1_000, 1_000, true, headroom, 1)
                .should_fuse()
        );
        assert!(
            LateMatCostGate::new()
                .with_mode(LateMaterializationMode::AlwaysFuseSingleRtt)
                .evaluate_list_elements_prefetch(nvme, 64 * 1024, 10, 1_000, false, headroom, 1)
                .should_fuse()
        );
        assert!(
            !gate
                .evaluate_list_elements_prefetch(s3, 512 * 1024, 1_000, 1_000, true, 128 * 1024, 1)
                .should_fuse()
        );
    }

    #[test]
    fn should_fuse_filter_reads_respects_granularity_and_headroom() {
        let gate = LateMatCostGate::new();
        // Zero bytes -> false
        assert!(!gate.should_fuse_filter_reads(500_000, true, 0, 2, 1024 * 1024));
        // Exceeds half headroom -> false
        assert!(!gate.should_fuse_filter_reads(500_000, true, 300_000, 2, 1024 * 1024));
        // Rowgroup-granular: 1_000 ppm threshold
        assert!(gate.should_fuse_filter_reads(1_000, true, 64 * 1024, 2, 1024 * 1024));
        assert!(!gate.should_fuse_filter_reads(999, true, 64 * 1024, 2, 1024 * 1024));
        // Non-rowgroup-granular: 20_000 ppm threshold
        assert!(gate.should_fuse_filter_reads(20_000, false, 64 * 1024, 2, 1024 * 1024));
        assert!(!gate.should_fuse_filter_reads(19_999, false, 64 * 1024, 2, 1024 * 1024));
    }

    #[test]
    fn expected_saved_bytes_differential_against_f64_oracle() {
        let selectivities = [
            0_u64, 1, 100, 1_000, 10_000, 150_000, 500_000, 999_000, 1_000_000,
        ];
        let single_row_counts = [0_u64, 1, 8, 64, 512, 8_192, 65_536];
        let chunk_sets: Vec<Vec<(u64, u64)>> = vec![
            vec![],
            vec![(1, 0), (64, 0)],
            vec![(1, 4_096)],
            vec![(64, 65_536)],
            vec![(8_192, 1_048_576)],
            vec![(65_536, 4_194_304)],
            // Mixed chunk granularities in one morsel (dictionary + fine pages + coarse segment).
            vec![(1, 4_096), (64, 65_536), (512, 262_144), (8_192, 1_048_576)],
            // Many tiny 1-byte chunks verifying fractional accumulation across chunks.
            vec![(1, 1); 1_000],
            // Multi-chunk with zero-row and zero-byte entries mixed in.
            vec![(0, 1_024), (8, 0), (16, 8_192), (128, 32_768)],
        ];

        let oracle = |chunks: &[(u64, u64)], ppm: u64| -> f64 {
            let s = (ppm.min(1_000_000) as f64) / 1_000_000.0;
            chunks
                .iter()
                .map(|&(rows, bytes)| (bytes as f64) * (1.0 - s).powf(rows as f64))
                .sum()
        };

        for &rows in &single_row_counts {
            let chunks = [(rows, 1_048_576_u64)];
            let mut prev = u64::MAX;
            for &ppm in &selectivities {
                let actual = LateMatCostGate::expected_saved_bytes(&chunks, ppm);
                let expected = oracle(&chunks, ppm);
                let diff = (actual as f64 - expected).abs();
                assert!(
                    diff <= 1.0 + expected * 1e-11,
                    "single chunk divergence at rows={rows}, ppm={ppm}: actual={actual}, oracle={expected:.3}"
                );
                assert!(
                    actual <= prev,
                    "expected_saved_bytes must be monotone non-increasing in selectivity (rows={rows}, ppm={ppm})"
                );
                prev = actual;
            }
        }

        for chunks in &chunk_sets {
            let mut prev = u64::MAX;
            for &ppm in &selectivities {
                let actual = LateMatCostGate::expected_saved_bytes(chunks, ppm);
                let expected = oracle(chunks, ppm);
                let diff = (actual as f64 - expected).abs();
                assert!(
                    diff <= 1.0 + expected * 1e-11,
                    "mixed chunk divergence at ppm={ppm}: actual={actual}, oracle={expected:.3}, chunks={chunks:?}"
                );
                assert!(
                    actual <= prev,
                    "expected_saved_bytes must be monotone non-increasing in selectivity (ppm={ppm})"
                );
                prev = actual;
            }
        }

        // Exact boundary values & overflow safety.
        let large = [(1, u64::MAX / 2), (1, u64::MAX / 2)];
        assert_eq!(
            LateMatCostGate::expected_saved_bytes(&large, 0),
            u64::MAX - 1
        );
        assert_eq!(LateMatCostGate::expected_saved_bytes(&large, 1_000_000), 0);
        assert_eq!(
            LateMatCostGate::expected_saved_bytes(&[(1, u64::MAX), (1, 100)], 0),
            u64::MAX
        );
    }

    #[test]
    fn decide_for_chunks_respects_true_chunk_granularity_without_64_row_clamp() {
        let gate = LateMatCostGate::new();
        let s3 = ObjectLatencyProfile::object_store(); // 30 ms RTT, 100 MiB/s -> 3.75 ms at 8 ways
        let nvme = ObjectLatencyProfile::nvme();
        let mem = ObjectLatencyProfile::in_memory();
        let headroom = 64 * 1024 * 1024;

        // Coarse 8,192-row 1 MiB chunk at 0.1% selectivity: (0.999)^8192 ~= 0.000276 (~289 B saved).
        // True model fuses into 1-RTT instead of wasting a round-trip!
        let coarse = [(8_192_u64, 1_048_576_u64)];
        let d_coarse = gate.decide_for_chunks(s3, &coarse, 1_000, headroom, 8);
        assert!(
            d_coarse.should_fuse(),
            "coarse 8192-row chunk at 0.1% saves ~289 B and must fuse on S3: {d_coarse:?}"
        );

        // Fine 64-row pages totaling 1 MiB at 0.1% selectivity: (0.999)^64 ~= 93.8% (~960 KiB saved,
        // ~9.4 ms > 3.75 ms penalty) -> stays 2-RTT!
        let fine = [(64_u64, 65_536_u64); 16];
        let d_fine = gate.decide_for_chunks(s3, &fine, 1_000, headroom, 8);
        assert!(
            !d_fine.should_fuse(),
            "fine 64-row pages at 0.1% save ~9.4 ms > 3.75 ms and must defer: {d_fine:?}"
        );

        // Very fine 8-row pages totaling 4 MiB at 15% selectivity: (0.85)^8 ~= 27.2% (~1.09 MiB,
        // ~10.9 ms saved). Defers at 8-way (10.9 ms > 3.75 ms) and fuses at 1-way (10.9 ms < 30 ms).
        let micro = [(8_u64, 32_768_u64); 128];
        assert!(
            !gate
                .decide_for_chunks(s3, &micro, 150_000, headroom, 8)
                .should_fuse()
        );
        assert!(
            gate.decide_for_chunks(s3, &micro, 150_000, headroom, 1)
                .should_fuse()
        );

        // Empty chunks, headroom cap, policy overrides, and low-RTT NVMe / in-memory checks.
        assert!(
            !gate
                .decide_for_chunks(s3, &[], 500_000, headroom, 1)
                .should_fuse()
        );
        assert!(
            !gate
                .decide_for_chunks(s3, &coarse, 500_000, 512 * 1024, 1)
                .should_fuse()
        );
        assert!(
            !gate
                .decide_for_chunks(mem, &coarse, 999_000, headroom, 1)
                .should_fuse()
        );
        assert!(
            !gate
                .decide_for_chunks(nvme, &coarse, 500_000, headroom, 1)
                .should_fuse()
        );
        assert!(
            gate.decide_for_chunks(nvme, &coarse, 850_000, headroom, 1)
                .should_fuse()
        );
        assert!(
            !gate
                .with_mode(LateMaterializationMode::AlwaysLate)
                .decide_for_chunks(s3, &coarse, 1_000_000, headroom, 1)
                .should_fuse()
        );
        assert!(
            gate.with_mode(LateMaterializationMode::AlwaysFuseSingleRtt)
                .decide_for_chunks(nvme, &fine, 0, headroom, 1)
                .should_fuse()
        );

        // Chunk-aware NVMe short-circuit helper: coarse 8192-row 1 MiB chunk at 5% selectivity
        // saves 0 bytes (< 75 us overhead -> false), while 16 fine 1-row 256 KiB chunks at 5% save
        // 3.8 MiB (~1.2 ms >= 75 us overhead -> true).
        assert!(!gate.should_short_circuit_nvme_for_chunks(&nvme, &coarse, 50_000));
        assert!(gate.should_short_circuit_nvme_for_chunks(&nvme, &[(1, 262_144); 16], 50_000));
        assert!(gate.should_short_circuit_nvme_for_chunks(&nvme, &coarse, 5_000));
    }
}
