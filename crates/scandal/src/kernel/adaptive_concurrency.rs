// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Pure sans-IO AIMD (Additive Increase / Multiplicative Decrease) adaptive concurrency controller.

/// Configuration for [`AdaptiveConcurrencyController`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct AdaptiveConcurrencyConfig {
    /// Minimum concurrency floor (clamped to at least `1`).
    pub min_concurrency: usize,
    /// Maximum concurrency ceiling.
    pub max_concurrency: usize,
    /// Initial concurrency limit.
    pub initial_concurrency: usize,
    /// Additive increase per full window of healthy completions.
    pub additive_increase: usize,
    /// Numerator for multiplicative decrease (e.g. `1` for `1/2`).
    pub multiplicative_decrease_num: usize,
    /// Denominator for multiplicative decrease (e.g. `2` for `1/2`).
    pub multiplicative_decrease_den: usize,
    /// RTT spike threshold multiplier relative to baseline RTT.
    pub rtt_spike_multiplier: u64,
    /// Minimum nanosecond interval between consecutive multiplicative decreases.
    pub cooldown_ns: u64,
}

impl AdaptiveConcurrencyConfig {
    /// Creates a default AIMD configuration bounded within `[min_concurrency, max_concurrency]`.
    #[must_use]
    pub const fn new(min_concurrency: usize, max_concurrency: usize) -> Self {
        let min = if min_concurrency == 0 {
            1
        } else {
            min_concurrency
        };
        let max = if max_concurrency < min {
            min
        } else {
            max_concurrency
        };
        let half = max / 2;
        let initial = if half < min { min } else { half };
        Self {
            min_concurrency: min,
            max_concurrency: max,
            initial_concurrency: initial,
            additive_increase: 1,
            multiplicative_decrease_num: 1,
            multiplicative_decrease_den: 2,
            rtt_spike_multiplier: 3,
            cooldown_ns: 50_000_000, // 50 ms
        }
    }
}

/// Sans-IO AIMD concurrency controller driven by explicit `now_ns: u64` host timestamps.
#[derive(Clone, Debug)]
pub struct AdaptiveConcurrencyController {
    config: AdaptiveConcurrencyConfig,
    current_limit: usize,
    baseline_rtt_ns: u64,
    last_decrease_ns: u64,
    healthy_completions: usize,
}

impl AdaptiveConcurrencyController {
    /// Creates a new controller from `config`.
    #[must_use]
    pub const fn new(config: AdaptiveConcurrencyConfig) -> Self {
        let min = if config.min_concurrency == 0 {
            1
        } else {
            config.min_concurrency
        };
        let max = if config.max_concurrency < min {
            min
        } else {
            config.max_concurrency
        };
        let initial = if config.initial_concurrency < min {
            min
        } else if config.initial_concurrency > max {
            max
        } else {
            config.initial_concurrency
        };
        Self {
            config: AdaptiveConcurrencyConfig {
                min_concurrency: min,
                max_concurrency: max,
                initial_concurrency: initial,
                ..config
            },
            current_limit: initial,
            baseline_rtt_ns: 0,
            last_decrease_ns: 0,
            healthy_completions: 0,
        }
    }

    /// Returns the current concurrency limit.
    #[inline]
    #[must_use]
    pub const fn current_limit(&self) -> usize {
        self.current_limit
    }

    /// Returns the current smoothed baseline RTT in nanoseconds (`0` if no samples yet).
    #[inline]
    #[must_use]
    pub const fn baseline_rtt_ns(&self) -> u64 {
        self.baseline_rtt_ns
    }

    /// Records a completed transfer's RTT sample at `now_ns` and returns the updated limit.
    pub fn on_transfer_sample_ns(&mut self, rtt_ns: u64, now_ns: u64) -> usize {
        if rtt_ns == 0 {
            return self.current_limit;
        }
        if self.baseline_rtt_ns == 0 {
            self.baseline_rtt_ns = rtt_ns;
        } else if rtt_ns
            > self
                .baseline_rtt_ns
                .saturating_mul(self.config.rtt_spike_multiplier)
        {
            return self.decrease(now_ns);
        } else {
            // Smooth baseline RTT with 7/8 previous + 1/8 sample.
            self.baseline_rtt_ns = (self
                .baseline_rtt_ns
                .saturating_mul(7)
                .saturating_add(rtt_ns))
                / 8;
        }

        self.healthy_completions = self.healthy_completions.saturating_add(1);
        if self.healthy_completions >= self.current_limit.max(1) {
            self.current_limit = self
                .current_limit
                .saturating_add(self.config.additive_increase)
                .min(self.config.max_concurrency);
            self.healthy_completions = 0;
        }
        self.current_limit
    }

    /// Records an explicit throttle signal (e.g. HTTP 429 / 503 SlowDown) at `now_ns`
    /// and returns the updated limit.
    pub fn on_throttle_ns(&mut self, now_ns: u64) -> usize {
        self.decrease(now_ns)
    }

    fn decrease(&mut self, now_ns: u64) -> usize {
        if self.last_decrease_ns > 0
            && now_ns.saturating_sub(self.last_decrease_ns) < self.config.cooldown_ns
        {
            return self.current_limit;
        }
        let den = self.config.multiplicative_decrease_den.max(1);
        self.current_limit = (self
            .current_limit
            .saturating_mul(self.config.multiplicative_decrease_num)
            / den)
            .max(self.config.min_concurrency);
        self.healthy_completions = 0;
        self.last_decrease_ns = now_ns;
        self.current_limit
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aimd_increases_additively_and_decreases_multiplicatively() {
        let mut cfg = AdaptiveConcurrencyConfig::new(2, 16);
        cfg.initial_concurrency = 4;
        cfg.cooldown_ns = 10_000_000;
        let mut ctrl = AdaptiveConcurrencyController::new(cfg);
        assert_eq!(ctrl.current_limit(), 4);

        // 4 healthy completions -> +1
        for i in 0..4 {
            ctrl.on_transfer_sample_ns(1_000_000, (i + 1) * 1_000_000);
        }
        assert_eq!(ctrl.current_limit(), 5);

        // Throttle -> halves to 2 (floor)
        ctrl.on_throttle_ns(20_000_000);
        assert_eq!(ctrl.current_limit(), 2);

        // Cooldown prevents immediate second decrease
        ctrl.on_throttle_ns(25_000_000);
        assert_eq!(ctrl.current_limit(), 2);

        // Severe RTT spike after cooldown -> decreases (clamped at min=2)
        ctrl.on_transfer_sample_ns(10_000_000, 40_000_000);
        assert_eq!(ctrl.current_limit(), 2);
    }
}
