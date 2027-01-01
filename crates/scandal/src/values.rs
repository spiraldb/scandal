//! Completed, immutable cell values. A host chooses the store and its byte
//! budget. Only an individual execution owns waiters and work in progress.
#[cfg(all(scandal_loom, feature = "loom"))]
use loom::sync::atomic::{AtomicU64, AtomicUsize};
use std::any::{Any, TypeId};
use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
#[cfg(not(all(scandal_loom, feature = "loom")))]
use std::sync::atomic::{AtomicU64, AtomicUsize};

use crate::plan::{Object, Value};
#[cfg(all(scandal_loom, feature = "loom"))]
pub(crate) use loom::sync::{Mutex, MutexGuard};
#[cfg(not(all(scandal_loom, feature = "loom")))]
pub(crate) use parking_lot::{Mutex, MutexGuard};
use rustc_hash::FxHashMap;

pub(crate) fn lock<T>(shard: &Mutex<T>) -> MutexGuard<'_, T> {
    #[cfg(all(scandal_loom, feature = "loom"))]
    return shard.lock().unwrap_or_else(|e| e.into_inner());
    #[cfg(not(all(scandal_loom, feature = "loom")))]
    shard.lock()
}

/// The parser type identifies a function item or closure, even when two
/// functions have the same signature or the linker merges their code.
#[derive(Clone, PartialEq, Eq, Ord, PartialOrd)]
pub struct Recipe {
    pub(crate) offset: u64,
    len: u64,
    parser: TypeId,
    hash: u64,
    options: Option<Arc<dyn Options>>,
}

trait Options: Any + Send + Sync {
    fn compare(&self, other: &dyn Any) -> Ordering;
}

impl<O: Ord + Send + Sync + 'static> Options for O {
    fn compare(&self, other: &dyn Any) -> Ordering {
        self.cmp(other.downcast_ref().expect("same parser and option type"))
    }
}

impl Ord for dyn Options {
    fn cmp(&self, other: &Self) -> Ordering {
        self.type_id()
            .cmp(&other.type_id())
            .then_with(|| self.compare(other))
    }
}

impl PartialOrd for dyn Options {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for dyn Options {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for dyn Options {}

impl Hash for Recipe {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.offset.hash(state);
        self.len.hash(state);
        self.parser.hash(state);
        self.hash.hash(state);
    }
}

impl Recipe {
    pub(crate) fn end(&self) -> u64 {
        self.offset + self.len
    }
    pub(crate) fn bytes(span: crate::plan::Span) -> Self {
        Self {
            offset: span.offset,
            len: span.len.into(),
            parser: TypeId::of::<vortex_buffer::ByteBuffer>(),
            hash: 0,
            options: None,
        }
    }

    pub(crate) fn new<F: 'static, T: 'static, O: Ord + Hash + Send + Sync + 'static>(
        range: std::ops::Range<u64>,
        options: &Arc<O>,
    ) -> Self {
        let mut hash = rustc_hash::FxHasher::default();
        options.hash(&mut hash);
        Self {
            offset: range.start,
            len: range.end - range.start,
            parser: TypeId::of::<(F, T, O)>(),
            hash: hash.finish(),
            options: (size_of::<O>() != 0).then(|| Arc::clone(options) as _),
        }
    }
}

pub(crate) type Key = (Arc<Object>, Recipe);

struct Entry {
    value: Option<Value>,
    bytes: usize,
    density: f64,
    hits: u64,
    priority: f64,
}

#[derive(Default)]
struct State {
    hits: u64,
    values: FxHashMap<Key, Entry>,
    rank: BTreeSet<(u64, Key)>,
}

/// GreedyDual-Size-Frequency. Eviction removes a reference. Active
/// consumers can finish with their own Arc, even across a replacement.
/// Sessions sharing a Store share its values, including reads, and each block keeps its allocator alive.
pub struct Store {
    capacity: usize,
    used: AtomicUsize,
    floor: AtomicU64,
    shards: Box<[Mutex<State>]>,
}

pub(crate) fn shard(key: &impl Hash, count: usize) -> usize {
    if count == 1 {
        return 0;
    }
    let mut hash = rustc_hash::FxHasher::default();
    key.hash(&mut hash);
    hash.finish() as usize % count
}

impl Store {
    /// For a serial host.
    pub fn new(bytes: usize) -> Arc<Self> {
        Self::with_workers(bytes, 1)
    }

    pub fn with_workers(bytes: usize, workers: usize) -> Arc<Self> {
        let workers = workers.max(1);
        Arc::new(Self {
            capacity: bytes,
            used: AtomicUsize::new(0),
            floor: AtomicU64::new(0),
            shards: (0..workers).map(|_| Mutex::default()).collect(),
        })
    }

    /// A hint for discovery. A cold bind needs the trailer even before
    /// the revision is known. Concurrent changes only affect reuse.
    pub fn is_empty(&self) -> bool {
        self.used.load(Relaxed) == 0
    }

    /// Successful lookups, including entries since evicted.
    pub fn hits(&self) -> u64 {
        self.shards.iter().map(|s| lock(s).hits).sum()
    }

    fn shard(&self, key: &Key) -> &Mutex<State> {
        &self.shards[shard(key, self.shards.len())]
    }

    pub(crate) fn get(&self, key: &Key) -> Option<Value> {
        let mut state = lock(self.shard(key));
        let State { values, rank, .. } = &mut *state;
        let entry = values.get_mut(key)?;
        let value = entry.value.clone()?;
        rank.remove(&(entry.priority.to_bits(), key.clone()));
        entry.hits = entry.hits.saturating_add(1);
        entry.priority =
            f64::from_bits(self.floor.load(Relaxed)) + entry.density * entry.hits as f64;
        rank.insert((entry.priority.to_bits(), key.clone()));
        state.hits += 1;
        Some(value)
    }

    pub(crate) fn insert(
        &self,
        key: Key,
        value: Value,
        weight: usize,
        cost: f64,
        shared_wait: Option<u64>,
    ) {
        let overhead = size_of::<(Key, Entry)>() + key.0.name.len() + key.0.revision.len();
        let bytes = weight.saturating_add(overhead);
        let density = cost.max(1.) / bytes as f64;
        // A miss can be checked several times while resolving inputs. Only
        // a second completed make establishes reuse of the physical value.
        let again = {
            let mut state = lock(self.shard(&key));
            match state.values.get(&key) {
                Some(entry) if entry.value.is_some() => return,
                Some(entry) => {
                    let priority = entry.priority;
                    self.used.fetch_sub(entry.bytes, Relaxed);
                    state.rank.remove(&(priority.to_bits(), key.clone()));
                    state.values.remove(&key);
                    true
                }
                None => false,
            }
        };
        // An independent read is worth saving immediately. For a byproduct,
        // keep a compact representation or one that fits the bytes
        // we would read to avoid another trip. Only remember the key
        // for a more expensive expansion until we see reuse.
        let keep = again || shared_wait.is_none_or(|wait| weight as u64 <= key.1.len.max(wait));
        let value = keep.then_some(value);
        let bytes = if keep { bytes } else { overhead };
        let priority = f64::from_bits(self.floor.load(Relaxed)) + density;
        // No shard owns a quota. Under pressure compare only the heads of
        // the sorted queues, holding at most one lock. A concurrent hit
        // can promote the victim, so recheck its score under that lock.
        loop {
            let used = self.used.load(Relaxed);
            if used == 0 || bytes <= self.capacity.saturating_sub(used) {
                break;
            }
            if bytes > self.capacity {
                return;
            }
            let Some((score, shard)) = self
                .shards
                .iter()
                .filter_map(|shard| {
                    let state = lock(shard);
                    state.rank.first().map(|(score, _)| (*score, shard))
                })
                .min_by_key(|v| v.0)
            else {
                break;
            };
            if score > priority.to_bits() {
                return;
            }
            let mut state = lock(shard);
            if state.rank.first().map(|v| v.0) != Some(score) || self.used.load(Relaxed) < used {
                continue;
            }
            let (_, victim) = state.rank.pop_first().unwrap();
            let entry = state.values.remove(&victim).unwrap();
            self.floor.fetch_max(score, Relaxed);
            self.used.fetch_sub(entry.bytes, Relaxed);
            drop(state);
            drop(entry);
        }
        let mut state = lock(self.shard(&key));
        if state.values.contains_key(&key) {
            return;
        }
        self.used.fetch_add(bytes, Relaxed);
        state.rank.insert((priority.to_bits(), key.clone()));
        state.values.insert(
            key,
            Entry {
                value,
                bytes,
                density,
                hits: 1,
                priority,
            },
        );
    }
}

#[cfg(test)]
impl Recipe {
    fn fixture<T: 'static>(len: u32, option: usize) -> Self {
        Self::new::<(), T, _>(0..len.into(), &Arc::new(option))
    }
}

#[cfg(all(test, scandal_loom, feature = "loom"))]
mod models {
    use super::*;
    use loom::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    use loom::thread;

    #[test]
    fn wanted_by_two() {
        loom::model(|| {
            let mut root = crate::decode::scope::Scope::<()>::default();
            root.names.add([(
                0,
                Object {
                    name: vec![1],
                    revision: vec![1],
                },
            )]);
            let root = Arc::new(root);
            let count = Arc::new(AtomicUsize::new(0));
            let want = move || {
                let scope = crate::decode::scope::Scope::below(&root);
                let cell =
                    crate::plan::Cell::keyed_range(crate::plan::Span::trailer(0, 1), (), |_, _| {
                        Ok(crate::plan::Step::Ready(42u32, 0))
                    });
                let slot = scope.intern(cell.erase());
                slot.1
                    .try_make(|| {
                        assert_eq!(count.fetch_add(1, SeqCst), 0);
                        Ok::<_, ()>(Some(Arc::new(42_u32)))
                    })
                    .unwrap()
                    .unwrap();
                slot
            };
            let other = thread::spawn(want.clone());
            assert!(Arc::ptr_eq(&want(), &other.join().unwrap()));
        });
    }

    #[test]
    fn sibling_can_retire_before_the_other_finishes() {
        loom::model(|| {
            let root = Arc::new(crate::decode::scope::Scope::<()>::default());
            let make = || {
                crate::plan::Cell::keyed_range(crate::plan::Span::trailer(0, 1), (), |_, _| {
                    Ok(crate::plan::Step::Ready(1u32, 0))
                })
                .erase()
            };
            let mut first = crate::decode::scope::Scope::below(&root);
            let mut second = crate::decode::scope::Scope::below(&root);
            first.hold(vec![make()]);
            let weak = Arc::downgrade(&first.intern(make()));
            second.hold(vec![make()]);
            let end = thread::spawn(move || drop(first));
            let held = weak.upgrade().expect("second owns a reference");
            assert!(Arc::ptr_eq(&held, &second.intern(make())));
            end.join().unwrap();
            drop((held, second));
            assert!(weak.upgrade().is_none());
        });
    }

    #[test]
    fn insertion_racing_with_drop() {
        loom::model(|| {
            let store = Store::new(size_of::<(Key, Entry)>() + 2);
            let key = |id| {
                (
                    Arc::new(Object {
                        name: vec![id],
                        revision: vec![],
                    }),
                    Recipe::fixture::<u32>(1, 0),
                )
            };
            store.insert(key(0), Arc::new(0), 1, 1., None);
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
            store.insert(key(1), Arc::new(1), 1, 4., None);
            read.join().unwrap();
            assert!(retired.upgrade().is_none());
            assert!(store.get(&key(0)).is_none());
            assert!(store.get(&key(1)).is_some());
        });
    }
}

#[cfg(all(test, not(scandal_loom)))]
mod tests {
    use super::*;

    #[test]
    fn the_amount_read_ahead_does_not_identify_a_footer() {
        let footer = |offset, end: u32| {
            let span = crate::plan::Span {
                object: 0,
                offset,
                len: end - offset as u32,
            };
            crate::plan::Cell::keyed(span, (), |_, _, _| Ok(crate::plan::Step::Ready(1u32, 1)))
                .erase()
        };
        let (suffix, whole, other) = (footer(90, 100), footer(0, 100), footer(0, 90));
        assert!(suffix.recipe() == whole.recipe());
        assert!(suffix.recipe() != other.recipe());
    }

    #[test]
    fn an_expansion_returns_its_buffer_until_another_consumer_makes_it() {
        let store = Store::new(1 << 20);
        let key = |i| {
            (
                Arc::new(Object {
                    name: vec![i],
                    revision: vec![],
                }),
                Recipe::fixture::<usize>(64, 0),
            )
        };
        let large = Arc::new(42usize);
        let released = Arc::downgrade(&large);
        // The bytes of the next range are already in hand. Only the
        // avoidable wait (128), not wait plus range (192), can pay for it.
        store.insert(key(0), large, 160, 100., Some(128));
        assert!(released.upgrade().is_none());
        // Rechecking a miss while resolving prerequisites cannot promote it.
        assert!(store.get(&key(0)).is_none());
        assert!(store.get(&key(0)).is_none());
        store.insert(key(0), Arc::new(42usize), 160, 100., Some(128));
        assert!(store.get(&key(0)).is_some());
    }

    #[test]
    fn one_read_saves_compact_byproducts_and_direct_inputs_immediately() {
        let store = Store::new(1 << 20);
        for (i, weight, wait) in [(0, 4096, None), (1, 128, Some(128)), (2, 64, Some(0))] {
            let key = (
                Arc::new(Object {
                    name: vec![i],
                    revision: vec![],
                }),
                Recipe::fixture::<usize>(64, 0),
            );
            store.insert(key.clone(), Arc::new(42usize), weight, 100., wait);
            assert!(store.get(&key).is_some());
        }
    }

    #[test]
    fn unrelated_hits_can_complete_while_one_shard_is_locked() {
        let workers = 16;
        let store = Store::with_workers(usize::MAX, workers);
        let keys: Vec<_> = (0..10_000usize)
            .map(|i| {
                let file = Object {
                    name: i.to_le_bytes().to_vec(),
                    revision: vec![1],
                };
                let key = (Arc::new(file), Recipe::fixture::<usize>(1, 0));
                store.insert(key.clone(), Arc::new(i), 1, 1., None);
                key
            })
            .collect();
        let held = store.shards[0].lock();
        let waiting = held.values.len();
        assert!(waiting > 0 && waiting < keys.len());
        std::thread::scope(|scope| {
            let handles: Vec<_> = keys
                .chunks(keys.len() / workers)
                .map(|chunk| {
                    let store = &store;
                    scope.spawn(move || {
                        let mut done = 0;
                        for key in chunk {
                            if shard(key, workers) == 0 {
                                continue;
                            }
                            let hit = store.get(key).unwrap().downcast::<usize>().unwrap();
                            assert_eq!(key.0.name, hit.to_le_bytes());
                            done += 1;
                        }
                        done
                    })
                })
                .collect();
            assert_eq!(
                handles
                    .into_iter()
                    .map(|h| h.join().unwrap())
                    .sum::<usize>(),
                keys.len() - waiting
            );
        });
        drop(held);
        for key in keys.iter().filter(|k| shard(k, workers) == 0) {
            assert!(store.get(key).is_some());
        }
        eprintln!(
            "{} of 10000 hits independent of the held shard",
            keys.len() - waiting
        );
    }

    #[test]
    fn a_single_budget_spans_all_shards() {
        let size = size_of::<(Key, Entry)>();
        let store = Store::with_workers(4 * size, 16);
        let key = |part| {
            (
                Arc::new(Object {
                    name: vec![],
                    revision: vec![],
                }),
                Recipe::fixture::<usize>(1, part),
            )
        };
        let other = (1..)
            .find(|&n| shard(&key(n), 16) != shard(&key(0), 16))
            .unwrap();
        store.insert(key(0), Arc::new(0), size, 1., None);
        store.insert(key(other), Arc::new(1), size, 2., None);
        assert!(store.get(&key(0)).is_some());
        assert!(store.get(&key(other)).is_some());
        store.insert(key(other), Arc::new(1), size, 100., None);
        assert_eq!(store.used.load(Relaxed), 4 * size);
        store.insert(key(other + 2), Arc::new(3), 5 * size, 1000., None);
        assert!(store.get(&key(0)).is_some());
        store.insert(key(other + 1), Arc::new(2), size, 5., None);
        assert!(store.get(&key(0)).is_none());
        assert!(store.get(&key(other)).is_some());
        let tiny = Store::with_workers(1, 16);
        tiny.insert(key(0), Arc::new(3), size, 1., None);
        assert!(tiny.get(&key(0)).is_some());
    }

    #[test]
    fn reuse_and_remake_cost_per_byte_compete_with_new_arrivals() {
        let size = size_of::<(Key, Entry)>();
        let store = Store::new(4 * size);
        let key = |part| {
            (
                Arc::new(Object {
                    name: vec![],
                    revision: vec![],
                }),
                Recipe::fixture::<usize>(1, part),
            )
        };
        let put = |part, cost| store.insert(key(part), Arc::new(part), size, cost, None);
        put(0, 2.);
        put(1, 3.);
        assert!(store.get(&key(0)).is_some());
        put(2, 5.);
        assert!(store.get(&key(1)).is_none());
        // A large, cheap candidate would have to displace both entries.
        let floor = store.floor.load(Relaxed);
        store.insert(key(3), Arc::new(3usize), 3 * size, 1., None);
        assert_eq!(floor, store.floor.load(Relaxed));
        assert!(store.get(&key(3)).is_none());
        assert!(store.get(&key(0)).is_some());
        assert!(store.get(&key(2)).is_some());
    }
}
