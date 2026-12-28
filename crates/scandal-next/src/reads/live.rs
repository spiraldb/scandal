//! Find a physical read through any surviving slice, including bytes
//! bridged before the decoder knew it would need them. No cache lease.
use super::*;

#[derive(Default)]
pub(super) struct Index {
    ranges: BTreeMap<(Address, usize), Weak<Allocation>>,
    longest: u64,
}

struct Allocation {
    index: Weak<Mutex<Index>>,
    key: Address,
    data: ByteBuffer,
    _credit: Charge,
}

impl Drop for Allocation {
    fn drop(&mut self) {
        if let Some(index) = self.index.upgrade() {
            index
                .lock()
                .ranges
                .remove(&(self.key.clone(), std::ptr::from_ref(self).addr()));
        }
        // Only after unlocking can returning credit wake another pull.
    }
}

impl Index {
    fn covering(&self, key: &Address) -> impl Iterator<Item = &Weak<Allocation>> {
        let mut last = key.clone();
        last.span.len = u32::MAX;
        let end = key.span.offset + u64::from(key.span.len);
        let start = end.saturating_sub(self.longest);
        self.ranges
            .range(..=(last, usize::MAX))
            .rev()
            .take_while(move |((k, _), _)| k.span.offset >= start && k.source == key.source)
            .filter_map(move |((k, _), v)| {
                (k.span.offset + u64::from(k.span.len) >= end).then_some(v)
            })
    }

    pub(super) fn contains(&self, key: &Address) -> bool {
        self.covering(key).any(|v| v.strong_count() != 0)
    }

    pub(super) fn lend(&self, key: &Address) -> Option<Bytes> {
        let owner = self.covering(key).find_map(Weak::upgrade)?;
        let at = (key.span.offset - owner.key.span.offset) as usize;
        let data = owner.data.slice_unaligned(at..at + key.span.len as usize);
        Some(Bytes(crate::scan::paid(data, owner), 0.))
    }
}

impl<W> Reads<W> {
    #[cfg(feature = "gather")]
    pub(crate) fn loans(
        &self,
        names: scope::Sources,
        host: Option<crate::scan::Lend>,
    ) -> crate::scan::Lend {
        let live = self.live.clone();
        Arc::new(move |span| {
            let key = Address {
                span,
                source: names.source(span.object),
                shared: false,
                record: false,
            };
            let loan = live.lock().lend(&key);
            loan.map(|bytes| bytes.0).or_else(|| host.as_ref()?(span))
        })
    }

    pub(crate) fn paid(&self, key: Address, data: ByteBuffer, credit: Charge) -> Bytes {
        let owner = Arc::new(Allocation {
            index: Arc::downgrade(&self.live),
            key: key.clone(),
            data: data.clone(),
            _credit: credit,
        });
        let mut index = self.live.lock();
        index.longest = index.longest.max(data.len() as u64);
        index
            .ranges
            .insert((key, Arc::as_ptr(&owner).addr()), Arc::downgrade(&owner));
        drop(index);
        Bytes(crate::scan::paid(data, owner), 0.)
    }
}
