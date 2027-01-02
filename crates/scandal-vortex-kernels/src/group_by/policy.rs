// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Sticky adaptive cardinality policy for local partial `GROUP BY` / `DISTINCT`.
//!
//! Replaces stateless per-morsel short-prefix sampling (which falsely bails out on
//! medium-cardinality workloads such as 4K groups in 64K-row morsels due to the
//! birthday paradox, while still paying canonicalization/hashing overhead on every
//! high-cardinality morsel) with full-morsel `groups / rows` accumulation across
//! morsels. Once enough rows have been observed (`min_decision_rows`) and the
//! cumulative distinct ratio exceeds `max_group_ratio_ppm`, local grouping switches
//! permanently to zero-overhead streaming passthrough (`Bypass`).

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// Default minimum cumulative input rows observed before deciding to bypass local grouping.
///
/// Ensures at least one substantial morsel (or several filtered morsels totaling 16K rows)
/// is measured in full before committing to bypass, avoiding birthday-paradox false positives
/// on medium-cardinality inputs (e.g. 4K groups in a 64K morsel).
pub const DEFAULT_MIN_DECISION_ROWS: u64 = 16_384;

/// Default maximum `groups / rows` ratio in parts per million (`750_000` = 75%) for which
/// local partial grouping remains worthwhile.
pub const DEFAULT_MAX_GROUP_RATIO_PPM: u64 = 750_000;

const PPM_DENOMINATOR: u128 = 1_000_000;

/// Configuration for [`GroupByCardinalityPolicy`] and [`AtomicGroupByCardinalityPolicy`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GroupByCardinalityConfig {
    /// Minimum cumulative rows observed before bypass can trigger.
    pub min_decision_rows: u64,
    /// Maximum acceptable `groups / rows` ratio in parts per million (`0..=1_000_000`).
    /// Bypass triggers strictly above this threshold (`groups / rows > max_group_ratio_ppm / 1e6`).
    pub max_group_ratio_ppm: u64,
}

impl Default for GroupByCardinalityConfig {
    fn default() -> Self {
        Self {
            min_decision_rows: DEFAULT_MIN_DECISION_ROWS,
            max_group_ratio_ppm: DEFAULT_MAX_GROUP_RATIO_PPM,
        }
    }
}

/// Outcome of consulting or updating the adaptive GroupBy cardinality policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GroupByCardinalityDecision {
    /// Continue performing local partial grouping on incoming morsels.
    Group,
    /// Bypass local partial grouping and emit streaming singleton partials directly.
    Bypass,
}

#[inline]
const fn exceeds_ratio(rows: u64, groups: u64, max_group_ratio_ppm: u64) -> bool {
    (groups as u128) * PPM_DENOMINATOR > (rows as u128) * (max_group_ratio_ppm as u128)
}

/// Pure sans-IO sticky adaptive cardinality policy for worker-local `GROUP BY` execution.
#[cfg(test)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupByCardinalityPolicy {
    config: GroupByCardinalityConfig,
    observed_rows: u64,
    observed_groups: u64,
    bypassed: bool,
}

#[cfg(test)]
impl Default for GroupByCardinalityPolicy {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
impl GroupByCardinalityPolicy {
    /// Creates a policy with [`GroupByCardinalityConfig::default`].
    #[must_use]
    pub const fn new() -> Self {
        Self::with_config(GroupByCardinalityConfig {
            min_decision_rows: DEFAULT_MIN_DECISION_ROWS,
            max_group_ratio_ppm: DEFAULT_MAX_GROUP_RATIO_PPM,
        })
    }

    /// Creates a policy with explicit `config`.
    #[must_use]
    pub const fn with_config(config: GroupByCardinalityConfig) -> Self {
        Self {
            config,
            observed_rows: 0,
            observed_groups: 0,
            bypassed: false,
        }
    }

    /// Returns `true` while local partial grouping should be attempted on the next morsel.
    #[inline]
    #[must_use]
    pub const fn should_group(&self) -> bool {
        !self.bypassed
    }

    /// Returns `true` once sticky bypass has triggered.
    #[cfg(test)]
    #[inline]
    #[must_use]
    pub const fn is_bypassed(&self) -> bool {
        self.bypassed
    }

    /// Records the full-morsel `(input_rows, output_groups)` result of local grouping and
    /// returns the updated decision for subsequent morsels.
    pub fn observe_morsel(
        &mut self,
        input_rows: u64,
        output_groups: u64,
    ) -> GroupByCardinalityDecision {
        if self.bypassed {
            return GroupByCardinalityDecision::Bypass;
        }
        if input_rows == 0 {
            return GroupByCardinalityDecision::Group;
        }
        let groups = output_groups.min(input_rows);
        self.observed_rows = self.observed_rows.saturating_add(input_rows);
        self.observed_groups = self.observed_groups.saturating_add(groups);
        if self.observed_rows >= self.config.min_decision_rows
            && exceeds_ratio(
                self.observed_rows,
                self.observed_groups,
                self.config.max_group_ratio_ppm,
            )
        {
            self.bypassed = true;
            return GroupByCardinalityDecision::Bypass;
        }
        GroupByCardinalityDecision::Group
    }
}

/// Lock-free scan-shared counterpart to [`GroupByCardinalityPolicy`] for concurrent workers.
///
/// Updates `observed_rows` (`Release`) strictly before `observed_groups` (`AcqRel`) and reads
/// `observed_rows` (`Acquire`) afterward so concurrent observations can never overestimate
/// `observed_groups / observed_rows` and falsely trigger bypass.
#[derive(Debug)]
pub struct AtomicGroupByCardinalityPolicy {
    config: GroupByCardinalityConfig,
    observed_rows: AtomicU64,
    observed_groups: AtomicU64,
    bypassed: AtomicBool,
}

impl Default for AtomicGroupByCardinalityPolicy {
    fn default() -> Self {
        Self::new()
    }
}

impl AtomicGroupByCardinalityPolicy {
    /// Creates an atomic policy with [`GroupByCardinalityConfig::default`].
    #[must_use]
    pub const fn new() -> Self {
        Self::with_config(GroupByCardinalityConfig {
            min_decision_rows: DEFAULT_MIN_DECISION_ROWS,
            max_group_ratio_ppm: DEFAULT_MAX_GROUP_RATIO_PPM,
        })
    }

    /// Creates an atomic policy with explicit `config`.
    #[must_use]
    pub const fn with_config(config: GroupByCardinalityConfig) -> Self {
        Self {
            config,
            observed_rows: AtomicU64::new(0),
            observed_groups: AtomicU64::new(0),
            bypassed: AtomicBool::new(false),
        }
    }

    /// Returns `true` while local partial grouping should be attempted on the next morsel.
    #[inline]
    #[must_use]
    pub fn should_group(&self) -> bool {
        !self.bypassed.load(Ordering::Relaxed)
    }

    /// Returns `true` once sticky bypass has triggered.
    #[cfg(test)]
    #[inline]
    #[must_use]
    pub fn is_bypassed(&self) -> bool {
        self.bypassed.load(Ordering::Relaxed)
    }

    /// Records a completed full-morsel `(input_rows, output_groups)` observation.
    pub fn observe_morsel(
        &self,
        input_rows: u64,
        output_groups: u64,
    ) -> GroupByCardinalityDecision {
        if self.bypassed.load(Ordering::Relaxed) {
            return GroupByCardinalityDecision::Bypass;
        }
        if input_rows == 0 {
            return GroupByCardinalityDecision::Group;
        }
        let groups = output_groups.min(input_rows);
        // Publish rows before groups so any thread reading `total_groups` sees at least
        // the corresponding `total_rows` via the Release/AcqRel/Acquire chain.
        self.observed_rows.fetch_add(input_rows, Ordering::Release);
        let total_groups = self
            .observed_groups
            .fetch_add(groups, Ordering::AcqRel)
            .saturating_add(groups);
        let total_rows = self.observed_rows.load(Ordering::Acquire);
        if total_rows >= self.config.min_decision_rows
            && exceeds_ratio(total_rows, total_groups, self.config.max_group_ratio_ppm)
        {
            self.bypassed.store(true, Ordering::Relaxed);
            return GroupByCardinalityDecision::Bypass;
        }
        GroupByCardinalityDecision::Group
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Brute-force floating-point oracle for the sticky adaptive policy.
    fn oracle_decisions(
        config: GroupByCardinalityConfig,
        morsels: &[(u64, u64)],
    ) -> Vec<GroupByCardinalityDecision> {
        let mut total_rows = 0u128;
        let mut total_groups = 0u128;
        let mut bypassed = false;
        let mut out = Vec::with_capacity(morsels.len());
        for &(rows, groups) in morsels {
            if bypassed {
                out.push(GroupByCardinalityDecision::Bypass);
                continue;
            }
            if rows > 0 {
                total_rows += u128::from(rows);
                total_groups += u128::from(groups.min(rows));
                if total_rows >= u128::from(config.min_decision_rows)
                    && total_groups * 1_000_000
                        > total_rows * u128::from(config.max_group_ratio_ppm)
                {
                    bypassed = true;
                }
            }
            out.push(if bypassed {
                GroupByCardinalityDecision::Bypass
            } else {
                GroupByCardinalityDecision::Group
            });
        }
        out
    }

    #[test]
    fn medium_cardinality_4k_groups_in_64k_morsels_never_bails_out() {
        let mut policy = GroupByCardinalityPolicy::new();
        let atomic = AtomicGroupByCardinalityPolicy::new();
        for _ in 0..32 {
            assert!(policy.should_group());
            assert!(atomic.should_group());
            assert_eq!(
                policy.observe_morsel(65_536, 4_096),
                GroupByCardinalityDecision::Group
            );
            assert_eq!(
                atomic.observe_morsel(65_536, 4_096),
                GroupByCardinalityDecision::Group
            );
        }
        assert!(!policy.is_bypassed());
        assert!(!atomic.is_bypassed());
    }

    #[test]
    fn high_cardinality_triggers_sticky_bypass_after_min_decision_rows() {
        let mut policy = GroupByCardinalityPolicy::new();
        let atomic = AtomicGroupByCardinalityPolicy::new();
        // 16 small 1,000-row morsels (16,000 < 16,384): not enough rows yet.
        for _ in 0..16 {
            assert_eq!(
                policy.observe_morsel(1_000, 950),
                GroupByCardinalityDecision::Group
            );
            assert_eq!(
                atomic.observe_morsel(1_000, 950),
                GroupByCardinalityDecision::Group
            );
        }
        // 17th morsel crosses 16,384 rows with 95% distinct -> sticky bypass.
        assert_eq!(
            policy.observe_morsel(1_000, 950),
            GroupByCardinalityDecision::Bypass
        );
        assert_eq!(
            atomic.observe_morsel(1_000, 950),
            GroupByCardinalityDecision::Bypass
        );
        assert!(!policy.should_group());
        assert!(!atomic.should_group());

        // Sticky: even if a subsequent morsel had 1 group, bypass remains active.
        assert_eq!(
            policy.observe_morsel(65_536, 1),
            GroupByCardinalityDecision::Bypass
        );
        assert_eq!(
            atomic.observe_morsel(65_536, 1),
            GroupByCardinalityDecision::Bypass
        );
        assert!(policy.is_bypassed());
        assert!(atomic.is_bypassed());
    }

    #[test]
    fn skewed_selectivities_and_boundary_ratios_match_oracle() {
        let config = GroupByCardinalityConfig::default();
        // Selectivities / distinct ratios: 0%, 0.1%, 50%, 75% (exact boundary), 75.01%, 99.9%, 100%.
        let cases: &[&[(u64, u64)]] = &[
            // 0% (empty morsels only)
            &[(0, 0), (0, 0), (0, 0)],
            // 0.1% distinct
            &[(65_536, 66), (65_536, 66), (65_536, 66)],
            // 50% distinct
            &[(65_536, 32_768), (65_536, 32_768)],
            // Exact 75% boundary: must NOT bypass (strictly > 75%).
            &[(16_384, 12_288), (65_536, 49_152)],
            // Just above 75% (12,289 / 16,384 > 0.75): must bypass.
            &[(16_384, 12_289), (65_536, 1)],
            // 99.9% distinct
            &[(65_536, 65_470), (65_536, 65_470)],
            // 100% distinct
            &[(65_536, 65_536), (65_536, 65_536)],
            // Skewed prefix (low card) transitioning to high card
            &[
                (16_384, 100),
                (65_536, 65_536),
                (65_536, 65_536),
                (65_536, 10),
            ],
            // Defensive clamping when output_groups > input_rows
            &[(20_000, 99_999)],
        ];

        for &morsels in cases {
            let expected = oracle_decisions(config, morsels);
            let mut policy = GroupByCardinalityPolicy::with_config(config);
            let atomic = AtomicGroupByCardinalityPolicy::with_config(config);
            let actual: Vec<_> = morsels
                .iter()
                .map(|&(r, g)| policy.observe_morsel(r, g))
                .collect();
            let actual_atomic: Vec<_> = morsels
                .iter()
                .map(|&(r, g)| atomic.observe_morsel(r, g))
                .collect();
            assert_eq!(actual, expected, "morsels={morsels:?}");
            assert_eq!(actual_atomic, expected, "atomic morsels={morsels:?}");
        }
    }

    #[test]
    fn deterministic_prng_sequences_match_oracle() {
        let mut state = 0x5EED_CAFE_BABE_1234_u64;
        let mut next = || {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            state
        };
        for _ in 0..200 {
            let config = GroupByCardinalityConfig {
                min_decision_rows: (next() % 32_768).max(1),
                max_group_ratio_ppm: next() % 1_000_001,
            };
            let len = (next() % 24) as usize + 1;
            let morsels: Vec<(u64, u64)> = (0..len)
                .map(|_| {
                    let rows = next() % 16_384;
                    let groups = if rows == 0 { 0 } else { next() % (rows + 1) };
                    (rows, groups)
                })
                .collect();
            let expected = oracle_decisions(config, &morsels);
            let mut policy = GroupByCardinalityPolicy::with_config(config);
            let actual: Vec<_> = morsels
                .iter()
                .map(|&(r, g)| policy.observe_morsel(r, g))
                .collect();
            assert_eq!(actual, expected);
        }
    }
}
