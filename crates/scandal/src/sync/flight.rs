//! Waiter-refcounted `FlightTable` with explicit `FlightState` handling abandonment cleanly.

#[cfg(all(loom, feature = "loom"))]
use loom::sync::Arc;
#[cfg(all(loom, feature = "loom"))]
use loom::sync::Mutex;

#[cfg(not(all(loom, feature = "loom")))]
use parking_lot::{Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};
#[cfg(not(all(loom, feature = "loom")))]
use std::sync::{Arc, OnceLock};

use std::fmt;
use std::hash::{BuildHasher, Hash};
#[cfg(all(loom, feature = "loom"))]
use std::sync::PoisonError;

use hashbrown::HashMap;
use rustc_hash::FxBuildHasher;
use vortex_error::{SharedVortexResult, vortex_err};

use super::waiter::{WaitQueue, Waiter};

/// Explicit state machine of an in-flight or resolved shared computation (`R1`, `R20`).
#[derive(Debug)]
pub enum FlightState<V> {
    /// Leader is actively computing the value; `waiters` followers are subscribed.
    InFlight { waiters: usize, queue: WaitQueue },
    /// The leader dropped before completion. Followers wake and can seek promotion.
    Abandoned { waiters: usize, queue: WaitQueue },
    /// Computation succeeded; cached inside the table until evicted or removed.
    Ready(V),
    /// Computation failed; shared error broadcast to current followers, then cleared on last drop.
    Failed(SharedVortexResult<V>),
}

struct FlightSlot<K, V> {
    key: K,
    #[cfg(not(all(loom, feature = "loom")))]
    ready: OnceLock<V>,
    state: Mutex<FlightState<V>>,
}

struct TableMap<K, V> {
    entries: HashMap<K, Arc<FlightSlot<K, V>>, FxBuildHasher>,
}

#[cfg(all(loom, feature = "loom"))]
const FLIGHT_SHARDS: usize = 2;
#[cfg(not(all(loom, feature = "loom")))]
const FLIGHT_SHARDS: usize = 64;

#[repr(align(64))]
struct FlightShard<K, V> {
    #[cfg(all(loom, feature = "loom"))]
    map: Mutex<TableMap<K, V>>,
    #[cfg(not(all(loom, feature = "loom")))]
    map: RwLock<TableMap<K, V>>,
}

/// Waiter-refcounted deduplication table for shared work (dictionary `values`, metadata, footers).
///
/// Guarantees that if the initiating worker drops or aborts mid-flight (`FlightLeader::drop`),
/// waiting followers are immediately woken via an epoch-checked [`Waiter`] and cleanly take over
/// leadership (when followers remain) or evict the dead slot (when zero followers remain) —
/// never hanging any worker (`R1`, `S0`).
pub struct FlightTable<K, V> {
    shards: Arc<[FlightShard<K, V>]>,
}

impl<K: fmt::Debug, V> fmt::Debug for FlightTable<K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlightTable").finish_non_exhaustive()
    }
}

impl<K, V> Default for FlightTable<K, V>
where
    K: Eq + Hash + Clone,
    V: Clone,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<K, V> Clone for FlightTable<K, V> {
    fn clone(&self) -> Self {
        Self {
            shards: Arc::clone(&self.shards),
        }
    }
}

/// Outcome of acquiring or subscribing to a key in [`FlightTable`].
#[derive(Debug)]
pub enum FlightAcquire<K: Eq + Hash + Clone, V: Clone> {
    /// Value was already computed and cached.
    Hit(V),
    /// Caller is elected leader and MUST compute + call [`FlightLeader::complete`] (or drop to abort).
    Leader(FlightLeader<K, V>),
    /// Poll the follower immediately and register a wake only on `Pending`.
    Joined(FlightFollower<K, V>),
}

/// Outcome of polling an existing [`FlightFollower`].
#[derive(Debug)]
pub enum FlightPoll<K: Eq + Hash + Clone, V: Clone> {
    /// Computation resolved (success or shared error).
    Ready(SharedVortexResult<V>),
    /// Still in flight; register waker on the returned epoch-checked [`Waiter`].
    Pending(Waiter),
    /// Previous leader aborted; this follower has been atomically promoted to [`FlightLeader`].
    Promoted(FlightLeader<K, V>),
}

impl<K, V> FlightTable<K, V>
where
    K: Eq + Hash + Clone,
    V: Clone,
{
    /// Creates an empty `FlightTable`.
    #[must_use]
    pub fn new() -> Self {
        let shards: Vec<FlightShard<K, V>> = (0..FLIGHT_SHARDS)
            .map(|_| FlightShard {
                #[cfg(all(loom, feature = "loom"))]
                map: Mutex::new(TableMap {
                    entries: HashMap::with_hasher(FxBuildHasher),
                }),
                #[cfg(not(all(loom, feature = "loom")))]
                map: RwLock::new(TableMap {
                    entries: HashMap::with_hasher(FxBuildHasher),
                }),
            })
            .collect();
        Self {
            shards: Arc::from(shards),
        }
    }

    #[inline]
    fn shard_idx(&self, key: &K) -> usize {
        let h = FxBuildHasher.hash_one(key);
        usize::try_from((h >> 32) & ((FLIGHT_SHARDS - 1) as u64)).unwrap_or(0)
    }

    /// Returns the number of tracked flight entries (in-flight or cached `Ready`).
    #[must_use]
    pub fn len(&self) -> usize {
        self.shards
            .iter()
            .map(|s| Self::read_map(&s.map).entries.len())
            .sum()
    }

    /// Returns `true` if no entries are present.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Acquires `key`: returns cached `Hit`, elects caller as `Leader`, or joins as a refcounted `FlightFollower`.
    pub fn acquire(&self, key: K) -> FlightAcquire<K, V> {
        let shard_idx = self.shard_idx(&key);
        let shard = &self.shards[shard_idx];

        {
            let map_guard = Self::read_map(&shard.map);
            if let Some(existing) = map_guard.entries.get(&key) {
                #[cfg(not(all(loom, feature = "loom")))]
                if let Some(val) = existing.ready.get() {
                    return FlightAcquire::Hit(val.clone());
                }
                let mut state = Self::lock_slot(&existing.state);
                match &mut *state {
                    FlightState::Ready(val) => {
                        return FlightAcquire::Hit(val.clone());
                    }
                    FlightState::InFlight { waiters, .. } => {
                        *waiters += 1;
                        let slot = Arc::clone(existing);
                        drop(state);
                        drop(map_guard);
                        return FlightAcquire::Joined(FlightFollower {
                            shards: Arc::clone(&self.shards),
                            shard_idx,
                            slot,
                            active: true,
                        });
                    }
                    FlightState::Abandoned { .. } | FlightState::Failed(_) => {}
                }
            }
        }

        let mut map_guard = Self::lock_map(&shard.map);

        if let Some(existing) = map_guard.entries.get(&key).cloned() {
            let mut state = Self::lock_slot(&existing.state);
            match &mut *state {
                FlightState::Ready(val) => {
                    drop(map_guard);
                    return FlightAcquire::Hit(val.clone());
                }
                FlightState::InFlight { waiters, .. } => {
                    *waiters += 1;
                    drop(state);
                    drop(map_guard);
                    return FlightAcquire::Joined(FlightFollower {
                        shards: Arc::clone(&self.shards),
                        shard_idx,
                        slot: existing,
                        active: true,
                    });
                }
                FlightState::Abandoned { waiters, queue } => {
                    // Take over leadership immediately while preserving existing followers.
                    let inherited_waiters = *waiters;
                    let inherited_queue = queue.clone();
                    *state = FlightState::InFlight {
                        waiters: inherited_waiters,
                        queue: inherited_queue,
                    };
                    drop(state);
                    drop(map_guard);
                    return FlightAcquire::Leader(FlightLeader {
                        shards: Arc::clone(&self.shards),
                        shard_idx,
                        slot: existing,
                        resolved: false,
                    });
                }
                FlightState::Failed(_) => {
                    // Replace stale failed entry with a fresh flight.
                }
            }
        }

        let slot = Arc::new(FlightSlot {
            key: key.clone(),
            #[cfg(not(all(loom, feature = "loom")))]
            ready: OnceLock::new(),
            state: Mutex::new(FlightState::InFlight {
                waiters: 0,
                queue: WaitQueue::new(),
            }),
        });
        map_guard.entries.insert(key, Arc::clone(&slot));
        drop(map_guard);

        FlightAcquire::Leader(FlightLeader {
            shards: Arc::clone(&self.shards),
            shard_idx,
            slot,
            resolved: false,
        })
    }

    /// Removes a cached key from the table if it is not currently `InFlight`.
    pub fn remove(&self, key: &K) -> Option<V> {
        let shard = &self.shards[self.shard_idx(key)];
        let mut map_guard = Self::lock_map(&shard.map);
        let is_ready = {
            let slot = map_guard.entries.get(key)?;
            let state = Self::lock_slot(&slot.state);
            matches!(&*state, FlightState::Ready(_))
        };
        if is_ready {
            let removed = map_guard.entries.remove(key)?;
            #[cfg(not(all(loom, feature = "loom")))]
            if let Some(val) = removed.ready.get() {
                return Some(val.clone());
            }
            let state = Self::lock_slot(&removed.state);
            if let FlightState::Ready(val) = &*state {
                return Some(val.clone());
            }
        }
        None
    }

    #[cfg(all(loom, feature = "loom"))]
    fn read_map(map: &Mutex<TableMap<K, V>>) -> loom::sync::MutexGuard<'_, TableMap<K, V>> {
        map.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[cfg(not(all(loom, feature = "loom")))]
    fn read_map(map: &RwLock<TableMap<K, V>>) -> RwLockReadGuard<'_, TableMap<K, V>> {
        map.read()
    }

    #[cfg(all(loom, feature = "loom"))]
    fn lock_map(map: &Mutex<TableMap<K, V>>) -> loom::sync::MutexGuard<'_, TableMap<K, V>> {
        map.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[cfg(not(all(loom, feature = "loom")))]
    fn lock_map(map: &RwLock<TableMap<K, V>>) -> RwLockWriteGuard<'_, TableMap<K, V>> {
        map.write()
    }

    #[cfg(all(loom, feature = "loom"))]
    fn lock_slot(state: &Mutex<FlightState<V>>) -> loom::sync::MutexGuard<'_, FlightState<V>> {
        state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[cfg(not(all(loom, feature = "loom")))]
    fn lock_slot(state: &Mutex<FlightState<V>>) -> parking_lot::MutexGuard<'_, FlightState<V>> {
        state.lock()
    }
}

/// RAII handle held by the single worker computing a flight's value.
///
/// Dropping without calling [`FlightLeader::complete`] transitions the flight to
/// [`FlightState::Abandoned`] (or removes it if zero followers are waiting) and wakes all
/// waiting followers so one promotes to leader without deadlock (`S0`).
pub struct FlightLeader<K: Eq + Hash + Clone, V: Clone> {
    shards: Arc<[FlightShard<K, V>]>,
    shard_idx: usize,
    slot: Arc<FlightSlot<K, V>>,
    resolved: bool,
}

impl<K: Eq + Hash + Clone + fmt::Debug, V: Clone> fmt::Debug for FlightLeader<K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlightLeader")
            .field("key", &self.slot.key)
            .field("resolved", &self.resolved)
            .finish()
    }
}

impl<K: Eq + Hash + Clone, V: Clone> FlightLeader<K, V> {
    #[inline]
    fn shard(&self) -> &FlightShard<K, V> {
        &self.shards[self.shard_idx]
    }

    /// Returns the key owned by this leader.
    #[must_use]
    pub fn key(&self) -> &K {
        &self.slot.key
    }

    /// Number of followers still subscribed to this flight.
    #[must_use]
    pub fn waiter_count(&self) -> usize {
        let state = FlightTable::<K, V>::lock_slot(&self.slot.state);
        match &*state {
            FlightState::InFlight { waiters, .. } | FlightState::Abandoned { waiters, .. } => {
                *waiters
            }
            FlightState::Ready(_) | FlightState::Failed(_) => 0,
        }
    }

    /// Completes the flight with `Ok(value)` (caching `Ready` in the table) or `Err(err)`
    /// (broadcasting the shared error to current followers and removing the failed entry from the map),
    /// waking all followers outside locks.
    pub fn complete(mut self, result: SharedVortexResult<V>) {
        self.resolved = true;
        let queue_to_wake = match result {
            Ok(val) => {
                let mut state = FlightTable::<K, V>::lock_slot(&self.slot.state);
                let prev_queue = match &*state {
                    FlightState::InFlight { queue, .. } | FlightState::Abandoned { queue, .. } => {
                        Some(queue.clone())
                    }
                    FlightState::Ready(_) | FlightState::Failed(_) => None,
                };
                #[cfg(not(all(loom, feature = "loom")))]
                {
                    let _ = self.slot.ready.set(val.clone());
                }
                *state = FlightState::Ready(val);
                prev_queue
            }
            Err(err) => {
                let mut map_guard = FlightTable::<K, V>::lock_map(&self.shard().map);
                let mut state = FlightTable::<K, V>::lock_slot(&self.slot.state);
                let prev_queue = match &*state {
                    FlightState::InFlight { queue, .. } | FlightState::Abandoned { queue, .. } => {
                        Some(queue.clone())
                    }
                    FlightState::Ready(_) | FlightState::Failed(_) => None,
                };
                if let Some(current) = map_guard.entries.get(&self.slot.key)
                    && Arc::ptr_eq(current, &self.slot)
                {
                    map_guard.entries.remove(&self.slot.key);
                }
                *state = FlightState::Failed(Err(err));
                prev_queue
            }
        };

        if let Some(queue) = queue_to_wake {
            let _ = queue.notify_all();
        }
    }

    /// Completes the flight and removes the entry from the table in a single critical section,
    /// waking all followers outside locks.
    pub fn complete_transient(mut self, result: SharedVortexResult<V>) {
        self.resolved = true;
        let queue_to_wake = {
            let mut map_guard = FlightTable::<K, V>::lock_map(&self.shard().map);
            let mut state = FlightTable::<K, V>::lock_slot(&self.slot.state);
            let prev_queue = match &*state {
                FlightState::InFlight { queue, .. } | FlightState::Abandoned { queue, .. } => {
                    Some(queue.clone())
                }
                FlightState::Ready(_) | FlightState::Failed(_) => None,
            };
            if let Some(current) = map_guard.entries.get(&self.slot.key)
                && Arc::ptr_eq(current, &self.slot)
            {
                map_guard.entries.remove(&self.slot.key);
            }
            match result {
                Ok(val) => {
                    #[cfg(not(all(loom, feature = "loom")))]
                    {
                        let _ = self.slot.ready.set(val.clone());
                    }
                    *state = FlightState::Ready(val);
                }
                Err(err) => {
                    *state = FlightState::Failed(Err(err));
                }
            }
            prev_queue
        };

        if let Some(queue) = queue_to_wake {
            let _ = queue.notify_all();
        }
    }
}

impl<K: Eq + Hash + Clone, V: Clone> Drop for FlightLeader<K, V> {
    fn drop(&mut self) {
        if self.resolved {
            return;
        }
        let queue_to_wake = {
            let mut map_guard = FlightTable::<K, V>::lock_map(&self.shard().map);
            let mut state = FlightTable::<K, V>::lock_slot(&self.slot.state);
            match &*state {
                FlightState::InFlight { waiters, queue } => {
                    let count = *waiters;
                    let q = queue.clone();
                    if count == 0 {
                        if let Some(current) = map_guard.entries.get(&self.slot.key)
                            && Arc::ptr_eq(current, &self.slot)
                        {
                            map_guard.entries.remove(&self.slot.key);
                        }
                        *state = FlightState::Abandoned {
                            waiters: 0,
                            queue: q.clone(),
                        };
                    } else {
                        *state = FlightState::Abandoned {
                            waiters: count,
                            queue: q.clone(),
                        };
                    }
                    Some(q)
                }
                FlightState::Abandoned { .. } | FlightState::Ready(_) | FlightState::Failed(_) => {
                    None
                }
            }
        };

        if let Some(queue) = queue_to_wake {
            let _ = queue.notify_all();
        }
    }
}

/// RAII follower subscription to an in-flight computation in [`FlightTable`].
pub struct FlightFollower<K: Eq + Hash + Clone, V: Clone> {
    shards: Arc<[FlightShard<K, V>]>,
    shard_idx: usize,
    slot: Arc<FlightSlot<K, V>>,
    active: bool,
}

impl<K: Eq + Hash + Clone + fmt::Debug, V: Clone> fmt::Debug for FlightFollower<K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlightFollower")
            .field("key", &self.slot.key)
            .field("active", &self.active)
            .finish()
    }
}

impl<K: Eq + Hash + Clone, V: Clone> FlightFollower<K, V> {
    /// Polls the flight status: returns `Ready`, `Pending(Waiter)`, or `Promoted(FlightLeader)`
    /// if the previous leader aborted. Only a pending follower can be polled again.
    /// Polling a completed or promoted follower returns an error.
    pub fn poll(&mut self) -> FlightPoll<K, V> {
        // Promotion transfers the right to this position. A later abandonment
        // must never allow the former follower to consume a peer's position.
        if !self.active {
            return FlightPoll::Ready(Err(std::sync::Arc::new(vortex_err!(
                "flight follower already resolved"
            ))));
        }
        let mut state = FlightTable::<K, V>::lock_slot(&self.slot.state);
        match &mut *state {
            FlightState::Ready(val) => {
                let out = Ok(val.clone());
                self.active = false;
                FlightPoll::Ready(out)
            }
            FlightState::Failed(err) => {
                let out = err.clone();
                self.active = false;
                FlightPoll::Ready(out)
            }
            FlightState::InFlight { queue, .. } => FlightPoll::Pending(queue.waiter()),
            FlightState::Abandoned { waiters, queue } => {
                // Consume this follower's waiter refcount and elect it as the new leader!
                *waiters = waiters.saturating_sub(1);
                let remaining = *waiters;
                let inherited_queue = queue.clone();
                *state = FlightState::InFlight {
                    waiters: remaining,
                    queue: inherited_queue,
                };
                self.active = false;
                drop(state);
                FlightPoll::Promoted(FlightLeader {
                    shards: Arc::clone(&self.shards),
                    shard_idx: self.shard_idx,
                    slot: Arc::clone(&self.slot),
                    resolved: false,
                })
            }
        }
    }
}

impl<K: Eq + Hash + Clone, V: Clone> Drop for FlightFollower<K, V> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let mut map_guard = FlightTable::<K, V>::lock_map(&self.shards[self.shard_idx].map);
        let mut state = FlightTable::<K, V>::lock_slot(&self.slot.state);
        match &mut *state {
            FlightState::InFlight { waiters, .. } => {
                *waiters = waiters.saturating_sub(1);
            }
            FlightState::Abandoned { waiters, .. } => {
                *waiters = waiters.saturating_sub(1);
                if *waiters == 0
                    && let Some(current) = map_guard.entries.get(&self.slot.key)
                    && Arc::ptr_eq(current, &self.slot)
                {
                    map_guard.entries.remove(&self.slot.key);
                }
            }
            FlightState::Ready(_) | FlightState::Failed(_) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{FlightAcquire, FlightPoll, FlightTable};

    #[test]
    #[cfg(not(all(loom, feature = "loom")))]
    fn a_promoted_follower_cannot_consume_the_next_followers_place() {
        let table = FlightTable::<u64, u64>::new();
        let FlightAcquire::Leader(leader) = table.acquire(1) else {
            unreachable!()
        };
        let FlightAcquire::Joined(mut first) = table.acquire(1) else {
            unreachable!()
        };
        let FlightAcquire::Joined(mut second) = table.acquire(1) else {
            unreachable!()
        };
        drop(leader);
        let FlightPoll::Promoted(replacement) = first.poll() else {
            unreachable!()
        };
        drop(replacement);
        assert!(matches!(first.poll(), FlightPoll::Ready(Err(_))));
        let FlightPoll::Promoted(last) = second.poll() else {
            unreachable!()
        };
        let FlightAcquire::Joined(mut observer) = table.acquire(1) else {
            unreachable!()
        };
        assert_eq!(last.waiter_count(), 1);
        last.complete(Ok(42));
        assert!(matches!(observer.poll(), FlightPoll::Ready(Ok(42))));
    }

    #[test]
    #[cfg(not(all(loom, feature = "loom")))]
    fn leader_abort_promotes_follower_and_never_hangs() {
        let table: FlightTable<u64, u64> = FlightTable::new();

        let leader = match table.acquire(42) {
            FlightAcquire::Leader(leader) => leader,
            other => unreachable!("expected Leader, got {other:?}"),
        };

        let mut follower1 = match table.acquire(42) {
            FlightAcquire::Joined(follower) => follower,
            other => unreachable!("expected Joined, got {other:?}"),
        };
        let mut follower2 = match table.acquire(42) {
            FlightAcquire::Joined(follower) => follower,
            other => unreachable!("expected Joined, got {other:?}"),
        };

        let waiter1 = match follower1.poll() {
            FlightPoll::Pending(w) => w,
            other => unreachable!("expected Pending, got {other:?}"),
        };
        assert!(!waiter1.has_advanced());

        // Leader aborts without completing!
        drop(leader);
        assert!(waiter1.has_advanced());

        // Follower 1 promotes cleanly to Leader, while Follower 2 stays subscribed.
        let promoted = match follower1.poll() {
            FlightPoll::Promoted(new_leader) => new_leader,
            other => unreachable!("expected Promoted, got {other:?}"),
        };
        assert_eq!(promoted.waiter_count(), 1);

        let waiter2 = match follower2.poll() {
            FlightPoll::Pending(w) => w,
            other => unreachable!("expected Pending, got {other:?}"),
        };
        assert!(!waiter2.has_advanced());

        promoted.complete(Ok(999));
        assert!(waiter2.has_advanced());

        match follower2.poll() {
            FlightPoll::Ready(Ok(val)) => assert_eq!(val, 999),
            other => unreachable!("expected Ready(Ok(999)), got {other:?}"),
        }

        // Subsequent acquires hit cached Ready value.
        match table.acquire(42) {
            FlightAcquire::Hit(val) => assert_eq!(val, 999),
            other => unreachable!("expected Hit(999), got {other:?}"),
        }
    }

    #[test]
    #[cfg(all(loom, feature = "loom"))]
    fn loom_flight_table_initiator_abort_linearizable() {
        loom::model(|| {
            let table: FlightTable<u32, u32> = FlightTable::new();
            let t_leader = table.clone();
            let t_follower = table.clone();

            let h1 = loom::thread::spawn(move || {
                match t_leader.acquire(1) {
                    FlightAcquire::Leader(leader) => {
                        // Drop leader immediately (initiator abort).
                        drop(leader);
                        None
                    }
                    FlightAcquire::Joined(mut follower) => loop {
                        match follower.poll() {
                            FlightPoll::Ready(res) => return res.ok(),
                            FlightPoll::Promoted(leader) => {
                                leader.complete(Ok(77));
                                return Some(77);
                            }
                            FlightPoll::Pending(_) => loom::thread::yield_now(),
                        }
                    },
                    FlightAcquire::Hit(v) => Some(v),
                }
            });

            let h2 = loom::thread::spawn(move || match t_follower.acquire(1) {
                FlightAcquire::Leader(leader) => {
                    leader.complete(Ok(77));
                    77
                }
                FlightAcquire::Joined(mut follower) => loop {
                    match follower.poll() {
                        FlightPoll::Ready(Ok(v)) => return v,
                        FlightPoll::Ready(Err(_)) => return 0,
                        FlightPoll::Promoted(leader) => {
                            leader.complete(Ok(77));
                            return 77;
                        }
                        FlightPoll::Pending(_) => loom::thread::yield_now(),
                    }
                },
                FlightAcquire::Hit(v) => v,
            });

            let _ = h1.join();
            let out2 = h2.join().unwrap_or(0);
            assert_eq!(out2, 77);
        });
    }
}
