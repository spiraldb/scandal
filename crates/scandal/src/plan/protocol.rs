//! Auxiliary files whose interpretation is defined by a table protocol.
use super::{Cell, FileFormat, Handles, Need, Pin, Plan, Requests, Span, Step, erase, sealed};
use crate::values::Recipe;
use std::any::{Any, TypeId};
use std::cmp::Ordering;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, LazyLock};
use vortex_array::memory::MemorySessionExt;
use vortex_error::VortexResult;
use vortex_session::{SessionExt, SessionVar, VortexSession};

// A weak reference pins the address without keeping a reader (and possibly
// its host) alive in the store. Distinct bound readers never alias.
#[derive(PartialEq, Eq, PartialOrd, Ord, Hash)]
enum Reader {
    Stateless((TypeId, TypeId)),
    Bound(BoundReader),
}

impl Reader {
    fn new(reader: &Arc<dyn FileFormat>) -> Self {
        reader.stateless().map_or_else(
            || Self::Bound(BoundReader(Arc::downgrade(reader))),
            Self::Stateless,
        )
    }
}

struct BoundReader(std::sync::Weak<dyn FileFormat>);

impl BoundReader {
    fn id(&self) -> *const () {
        self.0.as_ptr().cast()
    }
}
impl Hash for BoundReader {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.id().hash(state);
    }
}
impl Ord for BoundReader {
    fn cmp(&self, other: &Self) -> Ordering {
        self.id().cmp(&other.id())
    }
}
impl PartialOrd for BoundReader {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for BoundReader {
    fn eq(&self, other: &Self) -> bool {
        self.id() == other.id()
    }
}
impl Eq for BoundReader {}

/// Parsers of cached values never see the host's own plugins, only its allocator.
/// Building the standard registries costs more than most parses, so a host keeps one.
#[derive(Debug)]
pub(super) struct Standard(VortexSession);
impl Standard {
    pub(super) fn session(host: &VortexSession) -> VortexSession {
        let allocator = host.allocator();
        if let Some(standard) = host.get_opt::<Self>()
            && standard.0.allocator().ptr_eq(&allocator)
        {
            return standard.0.clone();
        }
        // Replacing the allocator affects future opens. Never mutate a
        // session already in use by a reader.
        let session = crate::session::new_scan_session().with_allocator(allocator);
        host.register(Self(session.clone()));
        session
    }
}

impl SessionVar for Standard {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

struct Binding<I> {
    index: Cell<I>,
    file: Cell<Arc<Plan>>,
    session: VortexSession,
}
type Open<I> = Box<dyn FnOnce() -> Binding<I> + Send + Sync>;

/// An auxiliary file with a protocol-defined interpretation. Open the
/// reader only when the index or a missing selection needs it.
pub struct Indexed<I> {
    binding: Arc<LazyLock<Binding<I>, Open<I>>>,
    object: u32,
    recipe: Recipe,
}

impl<I: Send + Sync + 'static> Indexed<I> {
    pub fn new<O, F>(
        span: Span,
        reader: Arc<dyn FileFormat>,
        host: &VortexSession,
        options: O,
        project: F,
    ) -> Self
    where
        O: Ord + Hash + Send + Sync + 'static,
        F: Fn(Cell<Arc<Plan>>, &O, &VortexSession) -> Cell<I> + Send + Sync + 'static,
    {
        const { assert!(size_of::<F>() == 0, "pass captured state as keyed options") }
        let opts = Arc::new((Reader::new(&reader), span.object, options));
        let recipe = Recipe::new::<F, I, _>(span.offset..span.offset + u64::from(span.len), &opts);
        let host = host.clone();
        let open: Open<I> = Box::new(move || {
            let session = Standard::session(&host);
            let file = reader.open(span, &session);
            let index = project(file.clone(), &opts.2, &session);
            Binding {
                index,
                file,
                session,
            }
        });
        Self {
            binding: Arc::new(LazyLock::new(open)),
            object: span.object,
            recipe,
        }
    }
    /// Each selection is a separate store entry.
    pub fn read<T, P, O, F>(&self, options: O, parse: F) -> Cell<T>
    where
        T: Send + Sync + 'static,
        P: Send + Sync + 'static,
        O: Ord + Hash + Send + Sync + 'static,
        F: Fn(&I, &O, Handles<'_, Cell<P>>, &VortexSession) -> VortexResult<Step<T, Vec<Cell<P>>>>
            + Send
            + Sync
            + 'static,
    {
        const { assert!(size_of::<F>() == 0, "pass captured state as keyed options") }
        let opts = Arc::new((self.recipe.clone(), options));
        let recipe = Recipe::new::<F, T, _>(0..self.recipe.end(), &opts);
        let binding = self.binding.clone();
        let index = Cell::recipe(Vec::new(), move |inputs, _| {
            type Args<I, P> = (Cell<I>, (Cell<Arc<Plan>>, Vec<Cell<P>>));
            if inputs.0.is_empty() {
                return Ok(Step::More(vec![
                    Need::Value(binding.index.erase()),
                    Need::Value(binding.file.erase()),
                ]));
            }
            let (index, (_, pages)) = Args::<I, P>::bind(inputs.0, 0, &(), sealed::Key);
            erase::<_, Args<I, P>>(
                parse(&index, &opts.1, pages, &binding.session)?,
                inputs.0.len(),
                0,
            )
        });
        index.pin(Pin {
            object: self.object,
            indexed: true,
            recipe: Some(recipe),
        })
    }

    /// The index can also be inspected before choosing a selection. Apply
    /// the same file restriction when this path populates the local slot.
    pub fn cell(&self) -> Cell<Arc<I>> {
        Cell::read(self.binding.index.clone(), |index| {
            Ok(Step::Ready(index, 0))
        })
        .pin(Pin {
            object: self.object,
            indexed: true,
            recipe: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::{default_buffer_pool, new_scan_session};

    #[test]
    fn changing_allocators_preserves_live_protocol_bindings() {
        let host = new_scan_session();
        let first = host.allocator();
        let live = Standard::session(&host);
        let second = default_buffer_pool();
        let host = host.with_allocator(second.clone());
        assert!(Standard::session(&host).allocator().ptr_eq(&second));
        assert!(live.allocator().ptr_eq(&first));
    }

    #[derive(Debug)]
    struct Seen;
    impl SessionVar for Seen {
        fn as_any(&self) -> &dyn Any {
            self
        }
        fn as_any_mut(&mut self) -> &mut dyn Any {
            self
        }
    }

    #[test]
    fn parsers_of_cached_ranges_share_one_session_apart_from_the_host() -> VortexResult<()> {
        let host = new_scan_session();
        let seen = |part: u32| {
            let bytes = vortex_buffer::ByteBuffer::copy_from([0]);
            let span = Span::trailer(part, 1);
            let cell = Cell::keyed_range_in(span, Some(bytes), (), |_, _, session| {
                let seen = session.get_opt::<Seen>().is_some();
                session.register(Seen);
                Ok(Step::Ready(seen, 0))
            });
            crate::seam::load(&cell, &host, |_| unreachable!("resident range"))
        };
        assert!(!*seen(0)?);
        assert!(*seen(1)?);
        assert!(host.get_opt::<Seen>().is_none());
        Ok(())
    }
}
