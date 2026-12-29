//! Resolve local numbers before flattening a recipe. A parser sees its numbered arguments,
//! while the byte registry and the queue see the revision named by the declaring scope.
use super::*;
use crate::plan::Object;
use crate::plan::{AnyCell, Need, Retained, SortKey};
use crate::values::{Mutex as MapLock, lock};
use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use std::sync::{OnceLock, Weak};

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) enum Source {
    Named(Arc<Object>, usize),
    Number(u32),
    Missing(u32),
}

#[derive(Clone, Debug)]
pub(crate) struct Address {
    /// A pull hint, deliberately outside the idempotency key.
    pub(crate) shared: bool,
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

/// Numbered objects, either already listed or pinned on first open.
#[derive(Clone, Default)]
pub enum Sources {
    #[default]
    Numbered,
    Listed(Arc<FxHashMap<u32, Arc<Object>>>, crate::files::Pins),
    Pinned(crate::files::Pins),
}

impl FromIterator<Object> for Sources {
    fn from_iter<I: IntoIterator<Item = Object>>(objects: I) -> Self {
        let mut names = Self::default();
        names.add((0..).zip(objects));
        names
    }
}

impl From<Vec<Object>> for Sources {
    fn from(objects: Vec<Object>) -> Self {
        objects.into_iter().collect()
    }
}

impl Sources {
    pub(crate) fn add(&mut self, objects: impl IntoIterator<Item = (u32, Object)>) {
        let mut objects = objects.into_iter().peekable();
        if objects.peek().is_none() {
            return;
        }
        if !matches!(self, Self::Listed(..)) {
            let pins = match std::mem::take(self) {
                Self::Pinned(pins) => pins,
                _ => Default::default(),
            };
            *self = Self::Listed(Default::default(), pins);
        }
        let Self::Listed(names, _) = self else {
            unreachable!()
        };
        Arc::make_mut(names).extend(objects.map(|(n, o)| (n, Arc::new(o))));
    }

    pub(crate) fn source(&self, id: u32) -> Source {
        self.resolve(id, false)
    }

    fn resolve(&self, id: u32, discovery: bool) -> Source {
        let pins = match self {
            Self::Numbered => return Source::Number(id),
            Self::Listed(names, pins) => {
                if let Some(object) = names.get(&id) {
                    return Source::named(object, Arc::as_ptr(object) as usize);
                }
                pins
            }
            Self::Pinned(pins) => pins,
        };
        let Some(slot) = pins.get(id as usize) else {
            return Source::Missing(id);
        };
        // Discovery opens the handle by ordinal, even for the same path twice.
        match slot.get() {
            Some(pin) if !discovery => Source::named(pin, std::ptr::from_ref(slot) as usize),
            _ => Source::Number(id),
        }
    }
}

pub(crate) type Arg<W> = (Address, Arc<Slot<VortexResult<Bytes>, W>>);
pub(crate) type Args<W> = Vec<Arg<W>>;
type RangeSlot<W> = Slot<VortexResult<Bytes>, W>;
type Keys<W> = FxHashMap<Address, RangeOwner<W>>;

// A speculative read can outlive its first page without making the
// declared value. Its next user may be in another group of the file.
enum RangeOwner<W> {
    Declared(Option<Arc<RangeSlot<W>>>),
    Borrowed(Weak<RangeSlot<W>>),
}

impl<W> RangeOwner<W> {
    fn get(&self) -> Option<Arc<RangeSlot<W>>> {
        match self {
            Self::Declared(slot) => slot.clone(),
            Self::Borrowed(slot) => slot.upgrade(),
        }
    }
}

/// A plan may hold a recipe for its entire scope. Other values live through their last user.
#[derive(PartialEq, Eq, Hash)]
enum Id {
    Local(usize),
    Physical(Source, crate::values::Recipe),
}

type Slots = MapLock<FxHashMap<Id, Weak<Shared>>>;

pub(crate) type Loan = Arc<dyn Fn(Span) -> Option<Bytes> + Send + Sync>;

pub(crate) struct Scope<W> {
    pub(crate) resident: Option<Loan>,
    pub(crate) names: Sources,
    pub(crate) store: Option<Arc<crate::values::Store>>,
    pub(crate) link: Option<Arc<scandal_core::Link>>,
    pub(crate) clock: fn() -> u64,
    declared_ranges: OnceLock<()>,
    keys: smallvec::SmallVec<[Mutex<Keys<W>>; 1]>,
    orders: Vec<SortKey>,
    made: smallvec::SmallVec<[Slots; 1]>,
    held: OnceLock<Mutex<FxHashMap<usize, Arc<Shared>>>>,
    lent: Vec<Retained>,
    above: Option<Arc<Scope<W>>>,
}

impl<W> Default for Scope<W> {
    fn default() -> Self {
        Self {
            resident: None,
            names: Sources::default(),
            store: None,
            link: None,
            clock: || 0,
            declared_ranges: OnceLock::new(),
            keys: smallvec::smallvec![Mutex::default()],
            orders: vec![],
            made: smallvec::smallvec![MapLock::default()],
            held: OnceLock::new(),
            lent: vec![],
            above: None,
        }
    }
}
impl<W> Scope<W> {
    pub(crate) fn execution(
        config: &mut crate::scan::Config,
        plan: &Plan,
        link: Arc<scandal_core::Link>,
    ) -> Self {
        let store = config.store.take().or_else(|| {
            (plan.has_objects() || !matches!(config.objects, Sources::Numbered))
                .then(|| crate::values::Store::with_workers(config.memory, config.workers))
        });
        let mut scope = Self {
            store,
            clock: config.clock,
            link: Some(link),
            #[cfg(any(test, feature = "audit"))]
            resident: config
                .resident
                .take()
                .map(|host| Arc::new(move |span| host(span).map(|b| Bytes::new(b, 0.))) as Loan),
            names: std::mem::take(&mut config.objects),
            ..Self::default()
        };
        scope
            .keys
            .resize_with(config.workers.max(1), Mutex::default);
        scope
            .made
            .resize_with(config.workers.max(1), MapLock::default);
        scope
    }

    fn ranges(&self, addr: &Address) -> &Mutex<Keys<W>> {
        &self.keys[crate::values::shard(addr, self.keys.len())]
    }

    fn slots(&self, id: &Id) -> &Slots {
        &self.made[crate::values::shard(id, self.made.len())]
    }

    pub(crate) fn below(above: &Arc<Self>) -> Self {
        Self {
            names: above.names.clone(),
            store: above.store.clone(),
            link: above.link.clone(),
            clock: above.clock,
            above: Some(above.clone()),
            ..Self::default()
        }
    }

    // A child is a contiguous part of every enclosing sorted run, even
    // when a single-child catalog is flattened before we open the file.
    pub(crate) fn inherit(&mut self, key: SortKey) {
        self.orders.push(key);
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
        self.names.add(objects.iter().cloned());
    }

    pub(crate) fn bind(&self, span: Span) -> Address {
        Address {
            shared: false,
            record: false,
            span,
            source: self.names.resolve(span.object, span.len == 0),
        }
    }

    pub(crate) fn keep(&self, slots: Vec<Arc<Shared>>) {
        if !slots.is_empty() {
            let mut held = self.held.get_or_init(Mutex::default).lock();
            for slot in slots {
                held.entry(Arc::as_ptr(&slot) as usize).or_insert(slot);
            }
        }
    }

    pub(crate) fn hold(&mut self, cells: Vec<Arc<dyn AnyCell>>) {
        let mut spans = vec![];
        for cell in cells {
            self.declare(&cell, &mut spans);
        }
        // All retained tails must be known before choosing the key for a prefix.
        for span in spans {
            self.declared_ranges.get_or_init(|| ());
            let addr = self.short(&self.bind(span));
            self.ranges(&addr)
                .lock()
                .entry(addr)
                .and_modify(|slot| *slot = RangeOwner::Declared(slot.get()))
                .or_insert(RangeOwner::Declared(None));
        }
    }

    fn declare(&mut self, cell: &Arc<dyn AnyCell>, spans: &mut Vec<Span>) {
        if let Some(value) = cell.ready() {
            self.lent.extend(value.downcast_ref::<Retained>().cloned());
            return;
        }
        let shared = self.intern(cell.clone());
        let mut held = self.held.get_or_init(Mutex::default).lock();
        if held.insert(Arc::as_ptr(&shared) as usize, shared).is_some() {
            return;
        }
        drop(held);
        if cell.recipe().is_some() {
            return;
        }
        for need in cell.inputs() {
            match need {
                Need::Value(child) => self.declare(child, spans),
                Need::Bytes(span) => spans.push(*span),
            }
        }
    }

    fn root(&self) -> &Self {
        let mut root = self;
        while let Some(parent) = &root.above {
            root = parent;
        }
        root
    }

    pub(super) fn key(&self, cell: &Arc<dyn AnyCell>) -> Option<crate::values::Key> {
        self.store.as_ref()?;
        let (number, recipe) = cell.recipe()?;
        let Source::Named(object, _) = self.names.source(number) else {
            return None;
        };
        if object.revision.is_empty() {
            return None;
        }
        Some((object, recipe))
    }

    pub(crate) fn available(&self, cell: &Arc<dyn AnyCell>) -> Option<crate::plan::Value> {
        if let Some(value) = cell.ready() {
            return Some(value);
        }
        let found = self.find(cell).map(|(_, slot)| slot);
        let slot = match found {
            Some(slot) if slot.1.get().is_some() => slot,
            other => super::reuse(self.store.as_ref().zip(self.key(cell)), || {
                other.unwrap_or_else(|| self.intern(cell.clone()))
            })?,
        };
        // A plan priced without these inputs must survive eviction and
        // the end of a sibling that first published this slot.
        let value = slot.1.get()?.clone();
        self.keep(vec![slot]);
        Some(value)
    }

    fn id(&self, cell: &Arc<dyn AnyCell>) -> Id {
        if let Some((number, recipe)) = cell.recipe() {
            let source = self.names.source(number);
            Id::Physical(source, recipe)
        } else {
            Id::Local(Arc::as_ptr(cell).cast::<()>() as usize)
        }
    }

    pub(crate) fn find(&self, cell: &Arc<dyn AnyCell>) -> Option<(&Self, Arc<Shared>)> {
        let id = self.id(cell);
        if matches!(id, Id::Physical(..)) {
            // Always resolve the caller's numbered inputs in its own namespace.
            return Some((self, lock(self.root().slots(&id)).get(&id)?.upgrade()?));
        }
        self.local(&id)
    }

    fn local(&self, id: &Id) -> Option<(&Self, Arc<Shared>)> {
        self.above
            .as_ref()
            .and_then(|a| a.local(id))
            .or_else(|| Some((self, lock(self.slots(id)).get(id)?.upgrade()?)))
    }

    pub(crate) fn intern(&self, cell: Arc<dyn AnyCell>) -> Arc<Shared> {
        let id = self.id(&cell);
        let owner = match id {
            Id::Physical(..) => self.root(),
            Id::Local(_) => {
                if let Some((_, slot)) = self.above.as_ref().and_then(|a| a.local(&id)) {
                    return slot;
                }
                self
            }
        };
        let mut made = lock(owner.slots(&id));
        if made.len() == made.capacity() {
            made.retain(|_, v| v.strong_count() > 0);
            let live = made.len();
            made.reserve(live);
        }
        let entry = made.entry(id).or_default();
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
            return Some(Bytes::new(bytes, 0.));
        }
        if let Some(lend) = &self.resident
            && self.names.source(addr.span.object) == addr.source
        {
            return lend(addr.span).filter(|b| b.0.len() == addr.span.len as usize);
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
                shared: addr.shared,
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

    pub(crate) fn extend(&self, addr: &Address, read: &Read<'_>) -> Option<VortexResult<Bytes>> {
        let head = self.short(addr);
        if head == *addr {
            return None;
        }
        let mut suffix = addr.clone();
        suffix.span.offset += u64::from(head.span.len);
        suffix.span.len -= head.span.len;
        let tail = self.lend(&suffix)?;
        Some(read(&head)?.map(|head| {
            Bytes::new(
                [head.0.as_slice(), tail.0.as_slice()].concat().into(),
                head.1,
            )
        }))
    }

    fn declared(&self, key: &Address) -> Option<parking_lot::MutexGuard<'_, Keys<W>>> {
        if let Some(above) = &self.above
            && let Some(keys) = above.declared(key)
        {
            return Some(keys);
        }
        self.declared_ranges.get()?;
        let keys = self.ranges(key).lock();
        matches!(keys.get(key), Some(RangeOwner::Declared(_))).then_some(keys)
    }

    fn registry(&self, addr: &Address) -> parking_lot::MutexGuard<'_, Keys<W>> {
        if addr.shared {
            self.root().ranges(addr).lock()
        } else {
            self.above
                .as_ref()
                .and_then(|a| a.declared(addr))
                .unwrap_or_else(|| self.ranges(addr).lock())
        }
    }

    pub(crate) fn keyed(&self, spans: Vec<Address>) -> (Args<W>, usize) {
        let mut new_bytes = 0;
        // A host loan can call back into the execution. Ask before
        // locking any range map and release unused loans after unlocking.
        let mut loans = std::iter::successors(Some(self), |s| s.above.as_deref())
            .any(|s| s.resident.is_some())
            .then(|| {
                spans
                    .iter()
                    .map(|a| self.lend(&self.short(a)))
                    .collect::<Vec<_>>()
            });
        // One owner for the run unless an enclosing recipe declared
        // some of its keys. Keep the lock local to the column.

        let args = spans
            .into_iter()
            .enumerate()
            .map(|(i, s)| {
                let addr = self.short(&s);
                let span = addr.span;
                let mut keys = self.registry(&addr);
                if keys.len() == keys.capacity() {
                    keys.retain(|_, owner| {
                        !matches!(owner, RangeOwner::Borrowed(w) if w.strong_count() == 0)
                    });
                    let live = keys.len();
                    keys.reserve(live);
                }
                let slot = keys
                    .entry(addr.clone())
                    .or_insert_with(|| RangeOwner::Borrowed(Weak::new()));
                let value = slot.get().unwrap_or_else(|| {
                    let cell = Arc::new(Slot::new(span.offset..span.offset + u64::from(span.len)));
                    let loan = match &mut loans {
                        Some(ready) => ready[i].take(),
                        None => self.lend(&addr),
                    };
                    match loan {
                        Some(bytes) => cell.land(Ok(bytes), |_| unreachable!()),
                        None => new_bytes += span.len as usize,
                    }
                    match slot {
                        RangeOwner::Declared(owner) => *owner = Some(cell.clone()),
                        RangeOwner::Borrowed(weak) => *weak = Arc::downgrade(&cell),
                    }
                    cell
                });
                (addr, value)
            })
            .collect();
        (args, new_bytes)
    }
}

impl Source {
    fn named(object: &Arc<Object>, id: usize) -> Self {
        // A path without a revision only identifies this open handle.
        let handle = if object.revision.is_empty() { id } else { 0 };
        Self::Named(object.clone(), handle)
    }
}

#[cfg(all(test, not(scandal_loom)))]
#[test]
fn distinct_handles_share_ranges_and_decodes_only_with_a_revision() {
    for revision in [vec![], vec![1]] {
        let names = Sources::Pinned(
            (0..2)
                .map(|_| {
                    OnceLock::from(Arc::new(Object {
                        name: vec![1],
                        revision: revision.clone(),
                    }))
                })
                .collect(),
        );
        let scope = Scope::<()> {
            names,
            ..Default::default()
        };
        let get = |object| {
            let span = Span {
                object,
                offset: 0,
                len: 10,
            };
            let cell = crate::plan::Cell::read(span, |_| Ok(crate::plan::Step::Ready(1u32, 0)))
                .keyed::<()>(object, 10, 0);
            (scope.bind(span), scope.intern(cell.erase()))
        };
        let (a, x) = get(0);
        let (b, y) = get(1);
        assert_eq!(a == b, !revision.is_empty());
        assert_eq!(Arc::ptr_eq(&x, &y), !revision.is_empty());
        assert!(Arc::ptr_eq(&x, &get(0).1));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::{Cell, Step};
    use crate::scan::Config;
    use vortex_array::dtype::DType;

    #[test]
    fn retired_private_ranges_do_not_accumulate() {
        let file = Scope::<()>::default();
        let page = |offset| {
            file.keyed(vec![file.bind(Span {
                object: 0,
                offset,
                len: 1,
            })])
            .0
        };
        let first = page(0);
        for i in 1..1024 {
            drop(page(i));
        }
        let retained = file
            .keys
            .iter()
            .map(|keys| keys.lock().len())
            .sum::<usize>();
        assert!(retained < 128, "{retained} ranges retained");
        assert!(Arc::ptr_eq(&first[0].1, &page(0)[0].1));
    }

    #[test]
    fn a_declared_block_survives_the_page_that_only_fetched_it() {
        for len in [1, 2] {
            declared_prefix(len);
        }
    }
    fn declared_prefix(len: u32) {
        let span = Span {
            object: 0,
            offset: 0,
            len,
        };
        let mut file = Scope::<()>::default();
        file.lent.push(Retained {
            object: 0,
            offset: 1,
            bytes: vec![2].into(),
        });
        let (args, _) = file.keyed(vec![file.bind(span)]);
        file.hold(vec![
            Cell::read(span, |_| Ok(Step::Ready(42usize, 1))).erase(),
        ]);
        let file = Arc::new(file);
        args[0]
            .1
            .land(Ok(Bytes::new(vec![1].into(), 0.)), |_| unreachable!());
        drop(args);
        let next = Scope::below(&file);
        assert!(next.keyed(vec![next.bind(span)]).0[0].1.get().is_some());
    }

    #[test]
    fn planned_hit_survives_eviction() {
        let object = Object {
            name: vec![1],
            revision: vec![2],
        };
        let file = Plan::concat(DType::Null, vec![])
            .unwrap()
            .with_objects([(0, object)])
            .unwrap();
        let plan = Plan::concat(DType::Null, vec![Arc::new(file)]).unwrap();
        let mut config = Config::new(crate::session::new_scan_session());
        config.memory = 1024;
        let (_, link) = config.resources();
        let root = Arc::new(Scope::<()>::execution(&mut config, &plan, link));
        let mut scope = Scope::below(&root);
        scope.list(plan.get(0).unwrap().objects());
        let store = root.store.as_ref().unwrap();
        let span = Span {
            object: 0,
            offset: 1,
            len: 1,
        };
        let cell = Cell::read(span, |_| Ok(Step::Ready(42usize, 1)))
            .keyed_range::<()>(span, 0)
            .erase();
        let key = scope.key(&cell).unwrap();
        store.insert(key.clone(), Arc::new(42usize), 600, 1., None);
        let mut spans = vec![];
        crate::decode::needs(
            &[Need::Value(cell.clone())],
            &scope,
            &mut spans,
            &mut vec![],
        );
        assert!(spans.is_empty());
        let mut other = key.clone();
        other.1.offset += 1;
        store.insert(other, Arc::new(0usize), 600, 100., None);
        assert!(store.get(&key).is_none());
        assert!(scope.find(&cell).unwrap().1.1.get().is_some());
    }
}
