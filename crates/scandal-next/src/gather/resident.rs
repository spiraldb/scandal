//! Physical buffers already paid for by a read. Scope is one pinned root.
//! A child that rebases object numbers cannot populate this map.
use std::collections::BTreeMap;
use super::*;
use crate::plan::{Retained, Span};
use vortex_buffer::ByteBuffer;

type Key = (u32, u64);
type Entry = (Retained, Charge);

#[derive(Default)]
pub(super) struct Resident {
    bytes: usize,
    ranges: BTreeMap<Key, Entry>,
}

impl Resident {
    pub fn lend(&self, span: Span) -> Option<ByteBuffer> {
        let (_, (r, _)) = self.ranges.range(..=(span.object, span.offset)).next_back()?;
        r.lend(span)
    }

    pub fn keep(&mut self, bank: &Arc<Memory>, span: Span, data: &ByteBuffer) {
        // Leave at least as much free for work as we keep for reuse.
        let mut cost = bank.empty();
        let size = size_of::<(Key, Entry)>();
        if self.bytes + data.len() + size > bank.available() || !cost.extend(size) {
            return;
        }
        let r = Retained { object: span.object, offset: span.offset, bytes: data.clone() };
        self.bytes += size + data.len();
        if let Some((prev, _)) = self.ranges.insert((span.object, span.offset), (r, cost)) {
            self.bytes -= size + prev.bytes.len();
        }
    }

    pub fn clear(&mut self) {
        self.ranges.clear();
        self.bytes = 0;
    }
}
