//! Auxiliary files whose interpretation is defined by a table protocol.
use super::{Cell, FileFormat, Plan, Span};
use super::{CellInner, Handles, Step};
use crate::values::Recipe;
use std::any::Any;
use std::cmp::Ordering;
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use vortex_array::memory::MemorySessionExt;
use vortex_error::VortexResult;
use vortex_session::{SessionExt, SessionVar, VortexSession};

// A weak reference pins the address without keeping a reader (and possibly
// its host) alive in the store. Distinct bound readers never alias.
struct Reader(std::sync::Weak<dyn FileFormat>);

impl Reader {
    fn id(&self) -> *const () {
        self.0.as_ptr().cast()
    }
}
impl Hash for Reader {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.id().hash(state);
    }
}
impl Ord for Reader {
    fn cmp(&self, other: &Self) -> Ordering {
        self.id().cmp(&other.id())
    }
}
impl PartialOrd for Reader {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for Reader {
    fn eq(&self, other: &Self) -> bool {
        self.id() == other.id()
    }
}
impl Eq for Reader {}

#[derive(Debug)]
struct Protocol(VortexSession);
impl SessionVar for Protocol {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

/// An auxiliary file with a protocol-defined interpretation. The reader
/// uses standard plugins and the host allocator.
pub struct Indexed<I> {
    index: Cell<I>,
    file: Cell<Arc<Plan>>,
    session: VortexSession,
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
        F: Fn(Cell<Arc<Plan>>, &O, &VortexSession) -> Cell<I> + 'static,
    {
        const { assert!(size_of::<F>() == 0, "pass captured state as keyed options") }
        let opts = Arc::new((Reader(Arc::downgrade(&reader)), span.object, options));
        let recipe = Recipe::new::<F, I, _>(span.offset..span.offset + u64::from(span.len), &opts);
        let session = host
            .get_or_insert_with(|| {
                Protocol(crate::session::new_scan_session().with_allocator(host.allocator()))
            })
            .0
            .clone();
        let file = reader.open(span, &session);
        let index = project(file.clone(), &opts.2, &session);
        Self {
            index,
            file,
            session,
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
        let ctx = self.session.clone();
        let mut index = Cell::read(
            (
                self.index.clone(),
                (self.file.clone(), Vec::<Cell<P>>::new()),
            ),
            move |(index, (_, pages))| parse(&index, &opts.1, pages, &ctx),
        );
        if let Some(CellInner::Read { share, .. }) = Arc::get_mut(&mut index.0) {
            *share = true;
        }
        index.with_recipe(self.object, recipe)
    }

    pub fn cell(&self) -> Cell<I> {
        self.index.clone()
    }
}
