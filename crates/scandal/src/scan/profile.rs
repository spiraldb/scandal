//! A poll is synchronous. Accumulate on the calling thread and publish to
//! that seat alone on return, even if the host moves it to another thread.
use super::Stats;
use std::cell::Cell;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

macro_rules! counters {
    ($($field:ident),*) => {
        #[allow(non_camel_case_types)]
        #[derive(Clone, Copy)]
        pub(crate) enum Event { $($field,)* End }
        impl WorkerTotals {
            pub fn collect(&self, stats: &mut Stats) {
                $(stats.$field += self.0[Event::$field as usize].load(Relaxed);)*
            }
        }
    };
}
counters!(
    files_opened,
    files_excluded,
    rows_considered,
    rows_delivered,
    bytes_decoded,
    store_hits,
    decode_ns,
    map_ns,
    zones_stats,
    zones_index,
    zones_bloom,
    zones_dict,
    zones_join,
    zones_top,
    values_tested
);

const N: usize = Event::End as usize;
thread_local! {
    static LOCAL: [Cell<u64>; N] = const { [const { Cell::new(0) }; N] };
}

impl Event {
    pub fn add(self, n: u64) {
        LOCAL.with(|a| {
            let c = &a[self as usize];
            c.set(c.get() + n);
        })
    }
}

#[derive(Default)]
#[repr(align(64))]
pub(crate) struct WorkerTotals([AtomicU64; N]);

impl WorkerTotals {
    pub fn during<T>(&self, work: impl FnOnce() -> T) -> T {
        LOCAL.with(|a| {
            let outer = a.each_ref().map(Cell::take);
            let result = work();
            for ((local, old), total) in a.iter().zip(outer).zip(&self.0) {
                let n = local.replace(old);
                if n != 0 {
                    total.store(total.load(Relaxed) + n, Relaxed);
                }
            }
            result
        })
    }
}

impl Stats {
    /// Scan counters in display order. Optional work is omitted when absent.
    pub fn metrics(&self) -> impl Iterator<Item = (std::borrow::Cow<'static, str>, u64)> {
        [
            ("files", self.files),
            ("files_opened", self.files_opened),
            ("files_excluded", self.files_excluded),
            ("rows_considered", self.rows_considered),
            ("rows_delivered", self.rows_delivered),
            ("reads", self.reads),
            ("bytes_read", self.bytes_read),
            ("bytes_decoded", self.bytes_decoded),
            ("store_hits", self.store_hits),
            ("read_ns", self.read_ns),
            ("decode_ns", self.decode_ns),
        ]
        .into_iter()
        .chain(
            [
                ("bytes_abandoned", self.bytes_abandoned),
                ("map_ns", self.map_ns),
                ("pages_decoded", self.pages_decoded),
                ("zones_stats", self.zones_stats),
                ("zones_index", self.zones_index),
                ("zones_bloom", self.zones_bloom),
                ("zones_dict", self.zones_dict),
                ("zones_join", self.zones_join),
                ("zones_top", self.zones_top),
                ("values_tested", self.values_tested),
            ]
            .into_iter()
            .filter(|(_, n)| *n != 0),
        )
        .map(|(name, n)| (std::borrow::Cow::Borrowed(name), n))
        .chain(
            self.filter_order
                .iter()
                .enumerate()
                .filter(|_| self.filter_order.len() > 1)
                .map(|(i, id)| (format!("test_{}", i + 1).into(), *id as u64)),
        )
    }
}
