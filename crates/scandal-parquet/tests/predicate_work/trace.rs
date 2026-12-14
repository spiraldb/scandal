//! Diagnostic join for one object and one ordered worker. Logical inputs
//! can share a transfer. The host bills the physical ID once, even on reuse.
#![allow(clippy::panic)]

use std::fmt::Debug;
use std::ops::Range;
use std::sync::mpsc;

use rustc_hash::{FxHashMap, FxHashSet};
use scandal::io::ByteRead;
use scandal::operator::scan::{EvidenceEvent, ScanBuilder};
use scandal_parquet::page_trace::{self, PageDecode};

struct Transfer {
    range: Range<u64>,
    consumers: Vec<(u64, Range<u64>)>,
    complete: bool,
}

pub(crate) struct Trace {
    events: mpsc::Receiver<EvidenceEvent>,
    requests: Vec<(u64, Range<u64>)>,
    reads: FxHashMap<u64, Transfer>,
    pub(crate) pages: Vec<PageDecode>,
    rejected: u64,
    proven: u64,
    expired: u64,
    exact: u64,
    emitted: u64,
    linked: FxHashSet<u64>,
    ambiguous: usize,
}

fn covers(range: &Range<u64>, target: &Range<u64>) -> bool {
    range.start <= target.start && range.end >= target.end
}

impl Trace {
    pub(crate) fn attach(
        builder: ScanBuilder,
        observe: impl Fn(EvidenceEvent) + Send + Sync + 'static,
    ) -> (Self, ScanBuilder) {
        let (tx, events) = mpsc::channel();
        let builder = builder.with_evidence_observer(move |event| {
            observe(event);
            let _ = tx.send(event);
        });
        (
            Self {
                events,
                requests: Vec::new(),
                reads: FxHashMap::default(),
                pages: Vec::new(),
                rejected: 0,
                proven: 0,
                expired: 0,
                exact: 0,
                emitted: 0,
                linked: FxHashSet::default(),
                ambiguous: 0,
            },
            builder,
        )
    }

    fn observe(&mut self) {
        for event in self.events.try_iter() {
            match event {
                EvidenceEvent::ScopeApplied {
                    live_before,
                    live_after,
                    newly_proven,
                    ..
                } => {
                    self.rejected += live_before - live_after;
                    self.proven += newly_proven;
                }
                EvidenceEvent::ProofExpired { .. } => self.expired += 1,
                EvidenceEvent::ExactEvaluated { rows, .. } => self.exact += rows,
                EvidenceEvent::Output { rows } => self.emitted += rows,
                EvidenceEvent::FilterRead { id, target, .. }
                | EvidenceEvent::Prefetched { id, target } => {
                    if let ByteRead::Range {
                        byte_offset,
                        len_bytes,
                        ..
                    } = target.read
                    {
                        self.requests
                            .push((id, byte_offset..byte_offset + u64::from(len_bytes)));
                    }
                }
                _ => {}
            }
        }
    }

    pub(crate) fn dispatch(&mut self, id: u64, range: Range<u64>) {
        self.observe();
        let consumers = self
            .requests
            .iter()
            .filter(|(_, target)| covers(&range, target))
            .cloned()
            .collect();
        let transfer = Transfer {
            range,
            consumers,
            complete: false,
        };
        assert!(self.reads.insert(id, transfer).is_none());
    }

    pub(crate) fn completed(&mut self, id: u64) {
        let transfer = self
            .reads
            .get_mut(&id)
            .unwrap_or_else(|| panic!("unissued read {id}"));
        assert!(!transfer.complete);
        transfer.complete = true;
    }

    /// Both hosts drain the whole queue synchronously between worker steps.
    /// Missed targets can be hits, and must not be charged to a later wave.
    pub(crate) fn end_wave(&mut self) {
        self.observe();
        self.requests.clear();
    }

    pub(crate) fn compute<T>(&mut self, run: impl FnOnce() -> T) -> T {
        let (result, pages) = page_trace::capture(run);
        for page in pages {
            let PageDecode::Indexed {
                offset,
                stored_bytes,
                ..
            } = page
            else {
                panic!("unattributed sequential decode")
            };
            let bytes = offset..offset + stored_bytes as u64;
            let mut possible = self
                .reads
                .values_mut()
                .filter(|r| r.complete && covers(&r.range, &bytes));
            let read = possible
                .next()
                .unwrap_or_else(|| panic!("no completed transfer for {bytes:?}"));
            if possible.next().is_some() {
                self.ambiguous += 1;
            } else {
                for (decision, target) in &read.consumers {
                    if target.start < bytes.end && bytes.start < target.end {
                        self.linked.insert(*decision);
                    }
                }
            }
            self.pages.push(page);
        }
        result
    }

    pub(crate) fn report(mut self, case: impl Debug, rtt: u64, rows: usize) {
        self.observe();
        assert_eq!(self.emitted, rows as u64);
        let mut seen = FxHashSet::default();
        let (mut dictionaries, mut bodies, mut calls, mut output) = (0, 0, 0, 0);
        let (mut repeats, mut repeat_calls, mut repeated_bytes) = (0, 0, 0);
        for &page in &self.pages {
            let PageDecode::Indexed {
                offset,
                dictionary,
                stored_bytes,
                body_bytes,
                codec_bytes,
            } = page
            else {
                panic!("unmeasured fallback")
            };
            dictionaries += usize::from(dictionary);
            bodies += body_bytes;
            calls += usize::from(codec_bytes.is_some());
            output += codec_bytes.unwrap_or_default();
            if !seen.insert(offset) {
                repeats += 1;
                repeat_calls += usize::from(codec_bytes.is_some());
                repeated_bytes += stored_bytes;
            }
        }
        assert!(!self.pages.is_empty());
        let mut bytes = 0;
        let mut unsettled = 0;
        for transfer in self.reads.values() {
            bytes += transfer.range.end - transfer.range.start;
            if !transfer.complete {
                unsettled += 1;
            }
        }
        assert_eq!(unsettled, 0);
        println!(
            "decode,{case:?},{rtt},{},{dictionaries},{bodies},{calls},{output},{repeats},{repeat_calls},{repeated_bytes},{},{},{},{},{},{bytes},{},{},{unsettled}",
            self.pages.len() - dictionaries,
            self.rejected,
            self.proven,
            self.expired,
            self.exact,
            self.emitted,
            self.linked.len(),
            self.ambiguous
        );
    }
}
