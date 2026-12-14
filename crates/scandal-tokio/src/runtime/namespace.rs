//! Host-side storage isolation for object identities and persistent cache keys.

use std::sync::{Arc, LazyLock, Weak};

use object_store::ObjectStore;
use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use uuid::Uuid;

use scandal::io::ObjectIdentity;

/// A prefix for object scopes shared by one logical store.
#[derive(Debug, Clone)]
pub struct StoreNamespace(Arc<[u8]>);

#[derive(Default)]
struct Registry {
    stores: FxHashMap<usize, (Weak<dyn ObjectStore>, StoreNamespace)>,
    until_sweep: usize,
}

static REGISTRY: LazyLock<Mutex<Registry>> = LazyLock::new(Mutex::default);

impl StoreNamespace {
    /// Reuse a random namespace across clones of the same live store. The registry
    /// holds only a weak reference, so it cannot keep a store or its resources alive.
    #[must_use]
    pub fn for_store(store: &Arc<dyn ObjectStore>) -> Self {
        let mut registry = REGISTRY.lock();
        // The weak reference pins the allocation until its address is removed
        // from the map. Only the UUID ever enters a cache key.
        let address = Arc::as_ptr(store).addr();
        if let Some((_, namespace)) = registry.stores.get(&address) {
            return namespace.clone();
        }

        // Amortize cleanup over new stores, keeping the common lookup O(1).
        if registry.until_sweep == 0 {
            registry
                .stores
                .retain(|_, (weak, _)| weak.strong_count() > 0);
            registry.until_sweep = registry.stores.len().max(64);
        }
        registry.until_sweep -= 1;

        let namespace = Self::isolated();
        registry
            .stores
            .insert(address, (Arc::downgrade(store), namespace.clone()));
        namespace
    }

    /// A fresh namespace for a snapshot without stable object revisions.
    /// Share it only among readers of this snapshot.
    #[must_use]
    pub fn isolated() -> Self {
        let mut prefix = b"store:uuid:".to_vec();
        prefix.extend_from_slice(Uuid::new_v4().as_bytes());
        Self(prefix.into())
    }

    /// Share cache keys across store handles and process restarts. Use the same
    /// name only when identical paths and versions identify identical bytes.
    #[must_use]
    pub fn named(name: &str) -> Self {
        let mut prefix = b"store:name:".to_vec();
        prefix.extend_from_slice(&(name.len() as u64).to_le_bytes());
        prefix.extend_from_slice(name.as_bytes());
        Self(prefix.into())
    }

    /// Extend the scope while preserving the original location and revision.
    /// Both prefix variants are self-delimiting, so arbitrary inner scopes are safe.
    #[must_use]
    pub fn scope(&self, mut identity: ObjectIdentity) -> ObjectIdentity {
        identity.scope = if identity.scope.is_empty() {
            Arc::clone(&self.0)
        } else {
            [self.0.as_ref(), identity.scope.as_ref()].concat().into()
        };
        identity
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use object_store::ObjectStore;
    use object_store::memory::InMemory;
    use object_store::path::Path;

    use scandal::io::ObjectIdentity;

    use super::StoreNamespace;
    use crate::runtime::ScanRuntime;

    #[test]
    fn store_identity_survives_handle_clones_but_does_not_retain_the_store() {
        let path = Path::from("data/part");
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let weak = Arc::downgrade(&store);
        let alias = Arc::clone(&store);
        let identity = ScanRuntime::object_store_path_identity(&store, &path);
        drop(store);
        assert_eq!(identity.location.as_ref(), "data/part");
        assert_eq!(
            identity,
            ScanRuntime::object_store_path_identity(&alias, &path)
        );
        drop(alias);
        assert!(weak.upgrade().is_none());

        let replacement: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        assert_ne!(
            identity,
            ScanRuntime::object_store_path_identity(&replacement, &path)
        );
    }

    #[test]
    fn names_and_inner_scopes_have_unambiguous_boundaries() {
        let mut object = ObjectIdentity::immutable("part", "v1");
        object.scope = Arc::from(&b"bc"[..]);
        let scoped = StoreNamespace::named("a").scope(object.clone());
        assert_eq!(scoped.revision, object.revision);
        assert_eq!(scoped.location, object.location);
        assert_eq!(scoped, StoreNamespace::named("a").scope(object.clone()));
        object.scope = Arc::from(&b"c"[..]);
        assert_ne!(scoped, StoreNamespace::named("a").scope(object.clone()));
        assert_ne!(scoped, StoreNamespace::named("ab").scope(object));
    }
}
