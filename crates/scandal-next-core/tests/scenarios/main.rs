//! Shared contract judge and cross-scan bank fairness.
#[path="../device/mod.rs"]
mod device;
mod contracts;
mod random {
    pub(super) struct Rng(pub(super) u64);
    impl Rng {
        pub(super) fn pick(&mut self, n: usize) -> usize {
            self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (self.0 >> 32) as usize % n
        }
    }
}
