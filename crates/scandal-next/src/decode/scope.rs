//! Resolve local numbers before flattening a recipe. A parser sees its numbered arguments,
//! while the byte registry and the queue see the revision named by the declaring scope.
use super::*;
use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use crate::plan::Object;
use crate::plan::{AnyCell, Evidence, Need, Retained, SortKey};
use std::sync::{OnceLock, Weak};

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) enum Source {
    Named(Arc<Object>),
    Number(u32),
    Missing(u32),
}

#[derive(Clone, Debug)]
pub(crate) struct Address {
    /// A pull hint, deliberately outside the idempotency key.
    pub(crate) record: bool,
    pub(crate) span: Span,
    pub(crate) source: Source,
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
pub(crate) struct Sources(Option<Arc<FxHashMap<u32, Arc<Object>>>>);

impl Sources {
    pub(crate) fn add(&mut self, objects: impl IntoIterator<Item = (u32, Object)>) {
        let mut objects = objects.into_iter().peekable();
        if objects.peek().is_some() {
            Arc::make_mut(self.0.get_or_insert_with(Default::default))
                .extend(objects.map(|(n, o)| (n, Arc::new(o))));
        }
    }

    pub(crate) fn source(&self, id: u32) -> Source {
        match &self.0 {
            None => Source::Number(id),
            Some(names) => names
                .get(&id)
                .cloned()
                .map_or(Source::Missing(id), Source::Named),
        }
    }
}

pub(crate) type Args<W> = Vec<(Address, Arc<Slot<VortexResult<Bytes>, W>>)>;
type Keys<W> =
    FxHashMap<Address, Weak<Slot<VortexResult<Bytes>, W>>>;

/// A plan may hold a recipe for its entire scope. Other values live through their last user.
pub(crate) struct Scope<W> {
    pub(crate) resident: Option<crate::scan::Lend>,
    pub(crate) names: Sources,
    pub(crate) values: Option<Arc<crate::values::Run>>,
    keys: Mutex<Keys<W>>,
    orders: Vec<SortKey>,
    made: Mutex<FxHashMap<usize, Weak<Shared>>>,
    held: OnceLock<Mutex<Vec<Arc<Shared>>>>,
    lent: Vec<Retained>,
    above: Option<Arc<Scope<W>>>,
}

impl<W> Default for Scope<W> {
    fn default() -> Self {
        Self {
            resident: None,
            names: Sources::default(),
            values: None,
            keys: Mutex::default(),
            orders: vec![],
            made: Mutex::default(),
            held: OnceLock::new(),
            lent: vec![],
            above: None,
        }
    }
}
impl<W> Scope<W> {
    pub(crate) fn below(above: &Arc<Self>) -> Self {
        Self {
            names: above.names.clone(),
            values: above.values.clone(),
            above: Some(above.clone()),
            ..Self::default()
        }
    }

    // A child is a contiguous part of every enclosing sorted run, even
    // when a single-child catalog is flattened before we open the file.
    pub(crate) fn inherit(&mut self, plan: &Plan) {
        self.orders
            .extend(plan.evidence().iter().filter_map(|e| match e {
                Evidence::Sorted(keys) => keys.first().copied(),
                _ => None,
            }));
    }

    pub(crate) fn orders(&self) -> impl Iterator<Item = SortKey> + '_ {
        std::iter::successors(Some(self), |s| s.above.as_deref())
            .flat_map(|s| s.orders.iter().copied())
    }

    pub(crate) fn list(&mut self, objects: &[(u32, Object)]) {
        if objects.is_empty() {
            return;
        }
        if self.held.get().is_some() || !self.lent.is_empty() {
            *self = Self::below(&Arc::new(std::mem::take(self)));
        }
        // File numbers in a nested object list need their own validators.
        self.values = None;
        self.names.add(objects.iter().cloned());
    }

    pub(crate) fn bind(&self, span: Span) -> Address {
        Address {
            record: false,
            span,
            source: self.names.source(span.object),
        }
    }

    pub(crate) fn keep(&mut self, slots: Vec<Arc<Shared>>) {
        if !slots.is_empty() {
            self.held.get_or_init(Mutex::default).lock().extend(slots);
        }
    }

    pub(crate) fn hold(&mut self, cells: Vec<Arc<dyn AnyCell>>) {
        let mut lent = std::mem::take(&mut self.lent);
        for cell in cells {
            self.declare(&cell, &mut lent);
        }
        self.lent = lent;
    }

    // Step::More can disclose new cells after the directory has opened.
    // Use exactly the same slots and range keys as a static declaration.
    // The enclosing file supplies its own trailer to the resolving turn.
    pub(crate) fn pin(&self, cell: &Arc<dyn AnyCell>) {
        self.declare(cell, &mut Vec::new());
    }

    fn declare(&self, cell: &Arc<dyn AnyCell>, lent: &mut Vec<Retained>) {
        if let Some(value) = cell.ready() {
            lent.extend(value.downcast_ref::<Retained>().cloned());
            return;
        }
        if self.find(cell).is_some() {
            return;
        }
        let mut held = self.held.get_or_init(Mutex::default).lock();
        if self.find(cell).is_some() {
            return;
        }
        held.push(self.intern(cell.clone()));
        drop(held);
        for need in cell.inputs() {
            match need {
                Need::Value(child) => self.declare(child, lent),
                Need::Bytes(span) => {
                    self.keys.lock().entry(self.bind(*span)).or_default();
                }
            }
        }
    }

    // Only name ranges on a miss. Two siblings can then subscribe to the
    // same read, including a prefix discovered by parsing a short trailer.
    pub(super) fn reserve(&self, needs: &[Need]) {
        let mut root = self;
        while let Some(parent) = &root.above {
            if parent.values.is_none() { break }
            root = parent;
        }
        for need in needs {
            if let Need::Bytes(span) = need {
                root.held.get_or_init(Mutex::default);
                root.keys.lock().entry(self.short(&self.bind(*span))).or_default();
            }
        }
    }

    pub(crate) fn available(&self, cell: &Arc<dyn AnyCell>) -> Option<crate::plan::Value> {
        cell.ready().or_else(|| {
            let slot = self.values.as_ref()?.slot(cell.recipe()?, cell);
            Some(slot.1.get()?.0.clone())
        })
    }

    pub(crate) fn find(
        &self,
        cell: &Arc<dyn AnyCell>,
    ) -> Option<(&Self, Arc<Shared>)> {
        if let Some(key) = cell.recipe() && let Some(run) = &self.values {
            return Some((self, run.active(key)?));
        }
        self.by_address(cell)
    }

    fn by_address(&self, cell: &Arc<dyn AnyCell>) -> Option<(&Self, Arc<Shared>)> {
        self.above.as_ref().and_then(|a| a.by_address(cell)).or_else(|| {
            let key = Arc::as_ptr(cell).cast::<()>() as usize;
            Some((self, self.made.lock().get(&key)?.upgrade()?))
        })
    }

    pub(crate) fn intern(
        &self,
        cell: Arc<dyn AnyCell>,
    ) -> Arc<Shared> {
        if let Some(key) = cell.recipe() && let Some(run) = &self.values {
            return run.slot(key, &cell);
        }
        if let Some((_, shared)) = self.above.as_ref().and_then(|a| a.by_address(&cell)) {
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

    pub(crate) fn share(&self, cells: Vec<Arc<dyn AnyCell>>) -> Vec<Arc<Shared>> {
        cells.into_iter().map(|c| self.intern(c)).collect()
    }

    pub(crate) fn lend(&self, addr: &Address) -> Option<Bytes> {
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
                record: addr.record,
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

    pub(crate) fn extend(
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

    fn declared(&self, key: &Address) -> Option<parking_lot::MutexGuard<'_, Keys<W>>> {
        if let Some(above) = &self.above
            && let Some(keys) = above.declared(key)
        {
            return Some(keys);
        }
        if self.held.get().is_none() {
            return None;
        }
        let keys = self.keys.lock();
        keys.contains_key(key).then_some(keys)
    }

    pub(crate) fn keyed(&self, spans: Vec<Address>) -> (Args<W>, usize) {
        let mut new_bytes = 0;
        // One owner for the run unless an enclosing recipe declared
        // some of its keys. Keep the lock local to the column.
        let mut local = None;
        let args = spans
            .into_iter()
            .map(|s| {
                let addr = self.short(&s);
                let span = addr.span;
                let mut enclosing = self.above.as_ref().and_then(|a| a.declared(&addr));
                let keys = match enclosing.as_mut() {
                    Some(keys) => keys,
                    None => local.get_or_insert_with(|| self.keys.lock()),
                };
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
