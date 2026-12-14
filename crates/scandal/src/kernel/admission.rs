//! The discovery calculation is independent of how the host drives work.
//! An exclusive owner can pass exact occupancy. Concurrent workers use
//! disjoint shares of a common limit and count their own occupied slots.

#[derive(Clone, Copy, Debug)]
pub(crate) struct DiscoveryLimits {
    expansion_slots: usize,
    byte_limit: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DiscoveryLimit {
    ExpansionSlots,
    Bytes,
}

impl DiscoveryLimits {
    #[must_use]
    pub const fn new(expansion_slots: usize, byte_limit: usize) -> Self {
        Self {
            expansion_slots,
            byte_limit,
        }
    }

    /// Bound a separate metadata wave independently of speculative payloads.
    /// The host's byte budget remains the hard upper bound.
    pub fn check(
        self,
        active_metadata_loads: usize,
        retained_bytes: usize,
        estimated_bytes: usize,
    ) -> Result<(), DiscoveryLimit> {
        if active_metadata_loads >= self.expansion_slots {
            return Err(DiscoveryLimit::ExpansionSlots);
        }
        if retained_bytes
            .checked_add(estimated_bytes)
            .is_none_or(|next| next > self.byte_limit)
        {
            return Err(DiscoveryLimit::Bytes);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::DiscoveryLimits;

    #[test]
    fn discovery_respects_both_limits_even_at_integer_boundaries() {
        let values = [0, 1, 2, 63, 64, 65, usize::MAX / 2, usize::MAX];
        for expansion_slots in values {
            for byte_limit in values {
                for active_metadata_loads in values {
                    for retained_bytes in values {
                        for estimated_bytes in values {
                            let expected = active_metadata_loads < expansion_slots
                                && retained_bytes as u128 + estimated_bytes as u128
                                    <= byte_limit as u128;
                            let limits = DiscoveryLimits::new(expansion_slots, byte_limit);
                            assert_eq!(
                                limits
                                    .check(active_metadata_loads, retained_bytes, estimated_bytes)
                                    .is_ok(),
                                expected
                            );
                        }
                    }
                }
            }
        }
    }
}
