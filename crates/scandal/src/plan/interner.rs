//! Identical pieces of independently pinned files can share their parse.
//! Keep a weak reference to the most recent result in the session.
use std::any::{Any, TypeId};
use std::sync::{Arc, Weak};

use arc_swap::ArcSwapOption;
use vortex_session::{SessionExt, SessionVar, VortexSession};

/// A keyed parser can reuse an identical sequence of bytes in another file.
#[derive(Default)]
pub struct Interner<'a>(pub(super) Option<&'a VortexSession>);

#[derive(Debug, Default)]
struct Recent(ArcSwapOption<Entry>);

#[derive(Debug)]
struct Entry {
    parser: TypeId,
    bytes: Box<[u8]>,
    value: Weak<dyn Any + Send + Sync>,
}

impl SessionVar for Recent {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

impl Interner<'_> {
    /// Parse a complete byte sequence with a function that cannot capture.
    pub fn parse<T, F>(&self, bytes: &[u8], parse: F) -> Option<Arc<T>>
    where
        T: Send + Sync + 'static,
        F: Fn(&[u8]) -> Option<Arc<T>> + 'static,
    {
        const { assert!(size_of::<F>() == 0, "an interned parser cannot capture") }
        let Some(session) = self.0 else {
            return parse(bytes);
        };
        let recent = session.get::<Recent>();
        let parser = TypeId::of::<(T, F)>();
        if let Some(entry) = recent.0.load().as_ref()
            && parser == entry.parser
            && bytes == entry.bytes.as_ref()
            && let Some(value) = entry.value.upgrade()
        {
            return value.downcast().ok();
        }
        let value = parse(bytes)?;
        recent.0.store(Some(Arc::new(Entry {
            parser,
            bytes: bytes.into(),
            value: Arc::downgrade(&value) as _,
        })));
        Some(value)
    }
}
