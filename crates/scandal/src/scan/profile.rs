//! A poll is synchronous. Accumulate on the calling thread and publish to
//! that seat alone on return, even if the host moves it to another thread.
use super::Stats;
use std::borrow::Cow;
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

#[cfg(any(test, feature = "counters"))]
fn indexed(name: &'static str, values: &[u64]) -> impl Iterator<Item = (Cow<'static, str>, u64)> {
    values
        .iter()
        .enumerate()
        .map(move |(i, &n)| (format!("{name}_{i}").into(), n))
}

impl Stats {
    /// Counters, gauges and indexed work in display order. Omit absent
    /// optional work and test order when there is no choice of order.
    pub fn metrics(&self) -> impl Iterator<Item = (Cow<'static, str>, u64)> {
        let metrics = [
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
        .map(|(name, n)| (Cow::Borrowed(name), n))
        .chain(
            self.filter_order
                .iter()
                .enumerate()
                .filter(|_| self.filter_order.len() > 1)
                .map(|(i, id)| (format!("test_{}", i + 1).into(), *id as u64)),
        )
        .chain([
            ("peak_bytes".into(), self.peak_bytes as u64),
            ("debt_bytes".into(), self.debt_bytes as u64),
            ("link_bytes_per_s".into(), self.link_bytes_per_s),
            ("link_latency_ns".into(), self.link_latency_ns),
            ("queued_bytes".into(), self.queued_bytes as u64),
            ("bytes_in_flight".into(), self.bytes_in_flight as u64),
            ("ready".into(), self.ready as u64),
            ("bytes_bridged".into(), self.bytes_bridged),
            ("bytes_overlapping".into(), self.bytes_overlapping),
            ("needs_withdrawn".into(), self.needs_withdrawn),
            ("files_visited".into(), self.files_visited),
        ]);

        #[cfg(any(test, feature = "counters"))]
        let metrics = metrics
            .chain([
                ("late_rejections".into(), self.late_rejections),
                ("max_pages_per_column".into(), self.max_pages_per_column),
            ])
            .chain(indexed("rows_decoded", &self.rows_decoded))
            .chain(indexed("late_tests", &self.late_tests))
            .chain(self.column_work.iter().enumerate().flat_map(|(i, column)| {
                column
                    .iter()
                    .enumerate()
                    .map(move |(j, &n)| (format!("column_work_{i}_{j}").into(), n))
            }))
            .chain(indexed("aggregate_work", &self.aggregate_work));
        metrics
    }
}
