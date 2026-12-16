// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Pure sans-IO AIMD adaptive concurrency controller.

/// Configuration for [`AdaptiveConcurrency`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct AdaptiveConcurrencyConfig {
    /// Minimum concurrency floor (clamped to at least 1).
    pub min_concurrency: usize,
    /// Maximum concurrency ceiling.
    pub max_concurrency: usize,
    /// Initial concurrency limit.
    pub initial_concurrency: usize,
    /// Additive increase step on healthy transfers.
    pub additive_increase: usize,
    /// Multiplicative decrease numerator (default: 1).
    pub multiplicative_decrease_num: usize,
    /// Multiplicative decrease denominator (default: 2).
    pub multiplicative_decrease_den: usize,
    /// RTT inflation factor over baseline RTT that triggers multiplicative decrease.
    pub rtt_inflation_factor: u64,
    /// Minimum nanoseconds between consecutive adjustments.
    pub cooldown_ns: u64,
}

impl AdaptiveConcurrencyConfig {
    /// Creates a default AIMD configuration bounded by `[min_concurrency, max_concurrency]`.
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
        let initial = min + (max - min) / 2;
        Self {
            min_concurrency: min,
            max_concurrency: max,
            initial_concurrency: initial,
            additive_increase: 1,
            multiplicative_decrease_num: 1,
            multiplicative_decrease_den: 2,
            rtt_inflation_factor: 2,
            cooldown_ns: 50_000_000,
        }
    }
}

/// Sans-IO AIMD (Additive Increase, Multiplicative Decrease) concurrency controller.
#[derive(Clone, Debug)]
pub struct AdaptiveConcurrency {
    config: AdaptiveConcurrencyConfig,
    current_limit: usize,
    baseline_rtt_ns: u64,
    last_adjustment_ns: u64,
    has_adjusted: bool,
}

impl AdaptiveConcurrency {
    /// Creates a new controller from `config`.
    #[must_use]
    pub fn new(config: AdaptiveConcurrencyConfig) -> Self {
        let min = config.min_concurrency.max(1);
        let max = config.max_concurrency.max(min);
        let initial = config.initial_concurrency.clamp(min, max);
        Self {
            config: AdaptiveConcurrencyConfig {
                min_concurrency: min,
                max_concurrency: max,
                initial_concurrency: initial,
                ..config
            },
            current_limit: initial,
            baseline_rtt_ns: 0,
            last_adjustment_ns: 0,
            has_adjusted: false,
        }
    }

    /// Returns the current concurrency limit.
    #[must_use]
    pub const fn current_limit(&self) -> usize {
        self.current_limit
    }

    /// Observes a completed transfer RTT sample at `now_ns` and returns the updated limit.
    pub fn observe_transfer_sample_ns(&mut self, rtt_ns: u64, now_ns: u64) -> usize {
        if rtt_ns == 0 {
            return self.current_limit;
        }
        if self.baseline_rtt_ns == 0 || rtt_ns < self.baseline_rtt_ns {
            self.baseline_rtt_ns = rtt_ns;
        }
        if self.has_adjusted
            && now_ns.saturating_sub(self.last_adjustment_ns) < self.config.cooldown_ns
        {
            return self.current_limit;
        }

        let inflated = self.baseline_rtt_ns > 0
            && rtt_ns
                > self
                    .baseline_rtt_ns
                    .saturating_mul(self.config.rtt_inflation_factor);

        if inflated {
            self.decrease(now_ns);
        } else {
            self.increase(now_ns);
        }
        self.current_limit
    }

    /// Observes an explicit throttle signal (e.g. HTTP 429/503 SlowDown) at `now_ns`.
    pub fn observe_throttle_ns(&mut self, now_ns: u64) -> usize {
        if self.has_adjusted
            && now_ns.saturating_sub(self.last_adjustment_ns) < self.config.cooldown_ns
        {
            return self.current_limit;
        }
        self.decrease(now_ns);
        self.current_limit
    }

    fn increase(&mut self, now_ns: u64) {
        self.current_limit = self
            .current_limit
            .saturating_add(self.config.additive_increase)
            .min(self.config.max_concurrency);
        self.last_adjustment_ns = now_ns;
        self.has_adjusted = true;
    }

    fn decrease(&mut self, now_ns: u64) {
        let den = self.config.multiplicative_decrease_den.max(1);
        let scaled = self
            .current_limit
            .saturating_mul(self.config.multiplicative_decrease_num)
            / den;
        self.current_limit = scaled.max(self.config.min_concurrency);
        self.last_adjustment_ns = now_ns;
        self.has_adjusted = true;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aimd_increases_on_healthy_and_decreases_on_throttle_and_high_rtt() {
        let mut cfg = AdaptiveConcurrencyConfig::new(2, 16);
        cfg.initial_concurrency = 8;
        cfg.cooldown_ns = 10;
        let mut aimd = AdaptiveConcurrency::new(cfg);
        assert_eq!(aimd.current_limit(), 8);

        // Healthy sample -> additive increase
        assert_eq!(aimd.observe_transfer_sample_ns(100, 100), 9);
        // Within cooldown -> no change
        assert_eq!(aimd.observe_transfer_sample_ns(100, 105), 9);
        // High RTT (> 2x baseline 100) -> multiplicative decrease
        assert_eq!(aimd.observe_transfer_sample_ns(250, 120), 4);
        // Throttle -> multiplicative decrease, floored at min_concurrency (2)
        assert_eq!(aimd.observe_throttle_ns(140), 2);
        assert_eq!(aimd.observe_throttle_ns(160), 2);
    }
}
