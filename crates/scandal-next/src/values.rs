//! Completed, immutable cell values. A host chooses the store and its byte
//! budget. Only an individual execution owns waiters and work in progress.
use std::any::{Any, TypeId};
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Weak};

#[cfg(all(loom, feature = "loom"))]
use loom::sync::Mutex;
#[cfg(not(all(loom, feature = "loom")))]
use std::sync::Mutex;
use rustc_hash::FxHashMap;
use scandal_next_core::{Estimate, Link};
use scandal_next_core::work::Slot;

use crate::decode::Shared;
use crate::plan::{AnyCell, Cell, Value};

/// The coordinates and interpretation of a file. Plans contain numbered
/// spans, so the object number is part of their interpretation too.
#[derive(Clone, Copy, Hash, PartialEq, Eq)]
pub struct Recipe {
    object: u32,
    offset: u64,
    len: u64,
    codec: TypeId,
    result: TypeId,
    part: usize,
}

/// Compare the host's exact pinned type without serializing it or relying
/// on a fingerprint. Hash by name, since most names have just one revision.
#[derive(Clone)]
pub struct Pin {
    name: Vec<u8>,
    version: Arc<dyn Version>,
}

trait Version: Any + Send + Sync {
    fn same(&self, other: &dyn Any) -> bool;
}

impl<V: Eq + Send + Sync + 'static> Version for V {
    fn same(&self, other: &dyn Any) -> bool {
        other.downcast_ref::<V>() == Some(self)
    }
}

impl Pin {
    pub fn new<V: Eq + Send + Sync + 'static>(name: Vec<u8>, version: V) -> Self {
        Self {
            name,
            version: Arc::new(version),
        }
    }
}
impl PartialEq for Pin {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name && self.version.as_ref().same(other.version.as_ref())
    }
}
impl Eq for Pin {}
impl Hash for Pin {
    fn hash<H: Hasher>(&self, h: &mut H) { self.name.hash(h) }
}

type Key = (Pin, Recipe);

struct Entry {
    value: Value,
    bytes: usize,
    density: f64,
    hits: u64,
    priority: f64,
}

#[derive(Default)]
struct State {
    values: FxHashMap<Key, Entry>,
    used: usize,
    floor: f64,
}

/// GreedyDual-Size-Frequency. Eviction removes a reference. Active
/// consumers can finish with their own Arc, even across a replacement.
pub struct Store {
    capacity: usize,
    state: Mutex<State>,
}

impl Store {
    pub fn new(capacity: usize) -> Arc<Self> {
        Arc::new(Self { capacity, state: Mutex::default() })
    }

    fn get(&self, key: &Key) -> Option<Value> {
        let mut state = self.state.lock().unwrap();
        let floor = state.floor;
        let entry = state.values.get_mut(key)?;
        entry.hits = entry.hits.saturating_add(1);
        entry.priority = floor + entry.density * entry.hits as f64;
        Some(entry.value.clone())
    }

    fn insert(&self, key: Key, value: Value, weight: usize, cost: f64) {
        let bytes = weight.saturating_add(size_of::<(Key, Entry)>()).saturating_add(key.0.name.len());
        if bytes > self.capacity { return }
        let density = cost / bytes as f64;
        let mut dropped = Vec::new();
        let mut state = self.state.lock().unwrap();
        if state.values.contains_key(&key) { return }
        let priority = state.floor + density;
        state.values.insert(key, Entry { value, bytes, density, hits: 1, priority });
        let mut used = state.used as u128 + bytes as u128;
        while used > self.capacity as u128 {
            let victim = state.values.iter()
                .min_by(|(_, a), (_, b)| a.priority.total_cmp(&b.priority))
                .map(|(k, _)| k.clone()).expect("at least the candidate");
            let entry = state.values.remove_entry(&victim).unwrap();
            state.floor = entry.1.priority;
            used -= entry.1.bytes as u128;
            dropped.push(entry);
        }
        state.used = used as usize;
        drop(state);
        drop(dropped);
    }
}

/// A store in one bind's file namespace. The callback observes an existing
/// pin only. It must never open a file or request a version.
#[derive(Clone)]
pub struct Binding {
    store: Arc<Store>,
    pin: Arc<dyn Fn(u32) -> Option<Pin> + Send + Sync>,
    clock: Arc<dyn Fn() -> u64 + Send + Sync>,
    estimate: Estimate,
}

impl Binding {
    pub fn new(
        store: Arc<Store>,
        estimate: Estimate,
        pin: impl Fn(u32) -> Option<Pin> + Send + Sync + 'static,
        clock: impl Fn() -> u64 + Send + Sync + 'static,
    ) -> Self {
        Self { store, pin: Arc::new(pin), clock: Arc::new(clock), estimate }
    }

    fn key(&self, recipe: Recipe) -> Option<Key> {
        Some(((self.pin)(recipe.object)?, recipe))
    }

    pub fn get<T: Any + Send + Sync>(&self, cell: &Cell<T>) -> Option<Arc<T>> {
        self.store.get(&self.key(cell.erase().recipe()?)?)?.downcast().ok()
    }

    pub(crate) fn run(self, link: Option<Arc<Link>>) -> Arc<Run> {
        Arc::new(Run { binding: self, link, slots: Mutex::default() })
    }
}

pub(crate) struct Run {
    pub(crate) binding: Binding,
    link: Option<Arc<Link>>,
    slots: Mutex<FxHashMap<Recipe, Weak<Shared>>>,
}

impl Run {
    pub(crate) fn slot(&self, recipe: Recipe, cell: &Arc<dyn AnyCell>) -> Arc<Shared> {
        if let Some(slot) = self.active(recipe) { return slot }
        // Resolve the validator outside either lock. Check again before
        // looking in the store, in case the previous maker just retired.
        let key = self.binding.key(recipe);
        let mut slots = self.slots.lock().unwrap();
        let entry = slots.entry(recipe).or_default();
        if let Some(slot) = entry.upgrade() { return slot }
        let slot = Arc::new((cell.clone(), Slot::new(0..0)));
        if let Some(value) = key.and_then(|k| self.binding.store.get(&k)) {
            slot.1.land((value, None), |_| unreachable!());
        }
        *entry = Arc::downgrade(&slot);
        slot
    }

    pub(crate) fn active(&self, recipe: Recipe) -> Option<Arc<Shared>> {
        self.slots.lock().unwrap().get(&recipe)?.upgrade()
    }

    pub(crate) fn available(&self, recipe: Recipe) -> Option<Value> {
        if let Some(slot) = self.active(recipe) {
            return Some(slot.1.get()?.0.clone());
        }
        self.binding.store.get(&self.binding.key(recipe)?)
    }

    pub(crate) fn now(&self) -> u64 { (self.binding.clock)() }

    pub(crate) fn publish(&self, recipe: Recipe, value: &Value, weight: usize, bytes: usize, trips: usize, cpu: u64) {
        let Some(key) = self.binding.key(recipe) else { return };
        let estimate = self.link.as_ref().map_or(self.binding.estimate, |l| l.estimate());
        let cost = estimate.cost_ns(bytes as f64, trips as f64, 0, cpu as f64);
        self.binding.store.insert(key, value.clone(), weight, cost);
    }
}

impl Recipe {
    pub(crate) fn file<C: 'static, T: 'static>(object: u32, len: u64, part: usize) -> Self {
        Self { object, offset: 0, len, codec: TypeId::of::<C>(), result: TypeId::of::<T>(), part }
    }
}

#[cfg(all(test, loom, feature = "loom"))]
mod models {
    use super::*;
    use loom::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    use loom::thread;

    #[test]
    fn wanted_by_two() {
        loom::model(|| {
            let run = Binding::new(Store::new(0), Estimate::LOCAL_DISK, |_| None, || 0).run(None);
            let count = Arc::new(AtomicUsize::new(0));
            let want = move || {
                let slot = run.slot(Recipe::file::<(), u32>(0, 1, 0), &Cell::ready(0_u32).erase());
                slot.1.try_make(|| {
                    assert_eq!(count.fetch_add(1, SeqCst), 0);
                    Ok::<_, ()>(Some((Arc::new(42_u32), None)))
                }).unwrap().unwrap();
                slot
            };
            let other = thread::spawn(want.clone());
            assert!(Arc::ptr_eq(&want(), &other.join().unwrap()));
        });
    }

    #[test]
    fn insertion_racing_with_drop() {
        loom::model(|| {
            let store = Store::new(size_of::<(Key, Entry)>() + 1);
            let key = |id| (Pin::new(vec![], id), Recipe::file::<(), u32>(0, 1, 0));
            store.insert(key(0), Arc::new(0), 1, 1.);
            let held = store.get(&key(0)).unwrap();
            let retired = Arc::downgrade(&held);
            let other = store.clone();
            let read = thread::spawn(move || {
                if let Some(value) = other.get(&key(0)) {
                    assert!(Arc::ptr_eq(&value, &held));
                }
                assert_eq!(held.downcast_ref::<i32>(), Some(&0));
                drop(held);
            });
            // More expensive than the first value even if the read won.
            store.insert(key(1), Arc::new(1), 1, 4.);
            read.join().unwrap();
            assert!(retired.upgrade().is_none());
            assert!(store.get(&key(0)).is_none());
            assert!(store.get(&key(1)).is_some());
        });
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;

    #[test]
    fn reuse_and_remake_cost_per_byte_compete_with_new_arrivals() {
        let size = size_of::<(Key, Entry)>();
        let store = Store::new(4 * size);
        let key = |part| (Pin::new(vec![], 0), Recipe::file::<(), usize>(0, 1, part));
        let put = |part, cost| store.insert(key(part), Arc::new(part), size, cost);
        put(0, 2.);
        put(1, 3.);
        assert!(store.get(&key(0)).is_some());
        put(2, 5.);
        assert!(store.get(&key(1)).is_none());
        // A large, cheap candidate would have to displace both entries.
        store.insert(key(3), Arc::new(3usize), 3 * size, 1.);
        assert!(store.get(&key(3)).is_none());
        assert!(store.get(&key(0)).is_some());
        assert!(store.get(&key(2)).is_some());
    }
}
