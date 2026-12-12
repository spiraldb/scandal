//! The admission calculation is independent of how the host drives work.
//! An exclusive owner can pass exact occupancy. Concurrent workers use
//! disjoint shares of a common limit and count their own occupied slots.

#[derive(Clone, Copy, Debug)]
pub(crate) struct AdmissionWindow {
    slots: usize,
    bytes: usize,
}

impl AdmissionWindow {
    #[must_use]
    pub const fn new(slots: usize, bytes: usize) -> Self {
        Self { slots, bytes }
    }

    /// Bound a separate metadata wave independently of speculative payloads.
    /// The host's byte budget remains the hard upper bound.
    #[must_use]
    pub fn can_discover(self, active: usize, retained: usize, estimate: usize) -> bool {
        active < self.slots
            && retained
                .checked_add(estimate)
                .is_some_and(|next| next <= self.bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::AdmissionWindow;

    #[test]
    fn discovery_respects_both_limits_even_at_integer_boundaries() {
        let values = [0, 1, 2, 63, 64, 65, usize::MAX / 2, usize::MAX];
        for slots in values {
            for bytes in values {
                for active in values {
                    for retained in values {
                        for cost in values {
                            let expected =
                                active < slots && retained as u128 + cost as u128 <= bytes as u128;
                            let window = AdmissionWindow::new(slots, bytes);
                            assert_eq!(window.can_discover(active, retained, cost), expected);
                        }
                    }
                }
            }
        }
    }
}
