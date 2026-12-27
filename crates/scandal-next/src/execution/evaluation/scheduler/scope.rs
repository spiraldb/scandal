//! Resolve local numbers before flattening a recipe. A parser sees its numbered arguments,
//! while the byte registry and the queue see the revision named by the declaring scope.
use super::*;
use crate::plan::{AnyCell, Evidence, Need, Retained, SortKey};
use std::sync::Weak;

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(super) enum Source {
    Named(Arc<Object>),
    Number(u32),
    Missing(u32),
}

#[derive(Clone, Debug)]
pub(crate) struct Address {
    pub(crate) span: Span,
    pub(super) source: Source,
}

impl Address {
    fn key(&self) -> (&Source, u64, u32) {
        (&self.source, self.span.offset, self.span.len)
    }
}

impl PartialEq for Address {
    fn eq(&self, other: &Self) -> bool {
        self.key() == other.key()
    }
}
impl Eq for Address {}
impl PartialOrd for Address {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Address {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.key().cmp(&other.key())
    }
}
impl std::hash::Hash for Address {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.key().hash(state)
    }
}

#[derive(Clone, Default)]
pub(super) struct Sources(Option<Arc<FxHashMap<u32, Arc<Object>>>>);

impl Sources {
    pub(super) fn add(&mut self, objects: impl IntoIterator<Item = (u32, Object)>) {
        let mut objects = objects.into_iter().peekable();
        if objects.peek().is_some() {
            Arc::make_mut(self.0.get_or_insert_with(Default::default))
                .extend(objects.map(|(n, o)| (n, Arc::new(o))));
        }
    }

    fn source(&self, id: u32) -> Source {
        match &self.0 {
            None => Source::Number(id),
            Some(names) => names
                .get(&id)
                .cloned()
                .map_or(Source::Missing(id), Source::Named),
        }
    }
}

type Keys =
    FxHashMap<Address, Weak<Slot<VortexResult<Bytes>, scandal_next_core::work::Resume<Op>>>>;

/// A plan may hold a recipe for its entire scope. Other values live through their last user.
#[derive(Default)]
pub(crate) struct Scope {
    pub(super) resident: Option<crate::scan::Lend>,
    pub(super) names: Sources,
    keys: Mutex<Keys>,
    orders: Vec<SortKey>,
    made: Mutex<FxHashMap<usize, Weak<pages::Shared>>>,
    held: Vec<Arc<pages::Shared>>,
    lent: Vec<Retained>,
    above: Option<Arc<Scope>>,
}

impl Scope {
    pub(super) fn below(above: &Arc<Self>) -> Self {
        Self {
            names: above.names.clone(),
            above: Some(above.clone()),
            ..Self::default()
        }
    }

    // A child is a contiguous part of every enclosing sorted run, even
    // when a single-child catalog is flattened before we open the file.
    pub(super) fn inherit(&mut self, plan: &Plan) {
        self.orders
            .extend(plan.evidence().iter().filter_map(|e| match e {
                Evidence::Sorted(keys) => keys.first().copied(),
                _ => None,
            }));
    }

    pub(super) fn orders(&self) -> impl Iterator<Item = SortKey> + '_ {
        std::iter::successors(Some(self), |s| s.above.as_deref())
            .flat_map(|s| s.orders.iter().copied())
    }

    pub(super) fn list(&mut self, objects: &[(u32, Object)]) {
        if objects.is_empty() {
            return;
        }
        if !self.held.is_empty() || !self.lent.is_empty() {
            *self = Self::below(&Arc::new(std::mem::take(self)));
        }
        self.names.add(objects.iter().cloned());
    }

    pub(in crate::execution::evaluation) fn bind(&self, span: Span) -> Address {
        Address {
            span,
            source: self.names.source(span.object),
        }
    }

    pub(crate) fn keep(&mut self, slots: Vec<Arc<pages::Shared>>) {
        self.held.extend(slots);
    }

    pub(super) fn hold(&mut self, cells: Vec<Arc<dyn AnyCell>>) {
        for cell in cells {
            if let Some(value) = cell.ready() {
                self.lent.extend(value.downcast_ref::<Retained>().cloned());
                continue;
            }
            if self.find(&cell).is_some() {
                continue;
            }
            self.held.push(self.intern(cell.clone()));
            for need in cell.inputs() {
                match need {
                    Need::Value(child) => self.hold(vec![child.clone()]),
                    Need::Bytes(span) => {
                        let key = self.bind(*span);
                        self.keys.get_mut().entry(key).or_default();
                    }
                }
            }
        }
    }

    pub(in crate::execution::evaluation) fn find(
        &self,
        cell: &Arc<dyn AnyCell>,
    ) -> Option<(&Self, Arc<pages::Shared>)> {
        self.above.as_ref().and_then(|a| a.find(cell)).or_else(|| {
            let key = Arc::as_ptr(cell).cast::<()>() as usize;
            Some((self, self.made.lock().get(&key)?.upgrade()?))
        })
    }

    pub(in crate::execution::evaluation) fn intern(
        &self,
        cell: Arc<dyn AnyCell>,
    ) -> Arc<pages::Shared> {
        if let Some((_, shared)) = self.above.as_ref().and_then(|a| a.find(&cell)) {
            return shared;
        }
        let mut made = self.made.lock();
        let entry = made
            .entry(Arc::as_ptr(&cell).cast::<()>() as usize)
            .or_default();
        entry.upgrade().unwrap_or_else(|| {
            let shared = Arc::new((cell, Slot::new(0..0)));
            *entry = Arc::downgrade(&shared);
            shared
        })
    }

    pub(super) fn share(&self, cells: Vec<Arc<dyn AnyCell>>) -> Vec<Arc<pages::Shared>> {
        cells.into_iter().map(|c| self.intern(c)).collect()
    }

    pub(in crate::execution::evaluation) fn lend(&self, addr: &Address) -> Option<Bytes> {
        if self.names.source(addr.span.object) == addr.source
            && let Some(bytes) = self.lent.iter().find_map(|r| r.lend(addr.span))
        {
            return Some(Bytes(bytes));
        }
        if let Some(lend) = &self.resident
            && self.names.source(addr.span.object) == addr.source
        {
            return lend(addr.span)
                .filter(|b| b.len() == addr.span.len as usize)
                .map(Bytes);
        }
        self.above.as_ref()?.lend(addr)
    }

    fn short(&self, addr: &Address) -> Address {
        let span = addr.span;
        let end = span.offset + u64::from(span.len);
        if !self.lent.is_empty()
            && self.names.source(span.object) == addr.source
            && let Some(r) = self.lent.iter().find(|r| {
                r.object == span.object
                    && (span.offset + 1..end).contains(&r.offset)
                    && r.offset + r.bytes.len() as u64 >= end
            })
        {
            return Address {
                span: Span {
                    len: (r.offset - span.offset) as u32,
                    ..span
                },
                source: addr.source.clone(),
            };
        }
        self.above
            .as_ref()
            .map_or_else(|| addr.clone(), |a| a.short(addr))
    }

    pub(in crate::execution::evaluation) fn extend(
        &self,
        addr: &Address,
        read: &Read<'_>,
    ) -> Option<VortexResult<Bytes>> {
        let head = self.short(addr);
        if head == *addr {
            return None;
        }
        let mut suffix = addr.clone();
        suffix.span.offset += u64::from(head.span.len);
        suffix.span.len -= head.span.len;
        let tail = self.lend(&suffix)?;
        Some(read(&head)?.map(|head| Bytes([head.as_slice(), tail.0.as_slice()].concat().into())))
    }

    fn declared(&self, key: &Address) -> Option<parking_lot::MutexGuard<'_, Keys>> {
        if let Some(above) = &self.above
            && let Some(keys) = above.declared(key)
        {
            return Some(keys);
        }
        if self.held.is_empty() {
            return None;
        }
        let keys = self.keys.lock();
        keys.contains_key(key).then_some(keys)
    }

    pub(super) fn keyed(&self, spans: Vec<Address>) -> (Args, usize) {
        let mut new_bytes = 0;
        let args = spans
            .into_iter()
            .map(|s| {
                let addr = self.short(&s);
                let span = addr.span;
                let mut keys = self
                    .above
                    .as_ref()
                    .and_then(|a| a.declared(&addr))
                    .unwrap_or_else(|| self.keys.lock());
                let slot = keys.entry(addr.clone()).or_default();
                let value = slot.upgrade().unwrap_or_else(|| {
                    let cell = Arc::new(Slot::new(span.offset..span.offset + u64::from(span.len)));
                    match self.lend(&addr) {
                        Some(bytes) => cell.land(Ok(bytes), |_| unreachable!()),
                        None => new_bytes += span.len as usize,
                    }
                    *slot = Arc::downgrade(&cell);
                    cell
                });
                (addr, value)
            })
            .collect();
        (args, new_bytes)
    }
}
