//! Owned snapshot of the engine metrics.
use crate::ffi::*;
use std::borrow::Cow;

pub type scandal_stats = Vec<(Cow<'static, str>, u64)>;

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_scan_stats(scan: *const scandal_scan) -> *mut scandal_stats {
    // SAFETY: the scan is live during snapshotting.
    guard(|| owned(unsafe { get(scan) }.scan.stats().metrics().collect()))
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_stats_len(stats: *const scandal_stats) -> usize {
    // SAFETY: the host lends a live snapshot.
    guard(|| unsafe { get(stats) }.len())
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_stats_get(
    stats: *const scandal_stats,
    i: usize,
) -> scandal_metric {
    guard(|| {
        // SAFETY: names remain live until the host frees this snapshot.
        let (name, value) = &unsafe { get(stats) }[i];
        scandal_metric {
            name: name.as_ref().into(),
            value: *value,
        }
    })
}
