//! Path resolution before a scan. All byte dependencies are ordinary cells.
use std::any::Any;
use std::sync::Arc;

use vortex_error::{VortexResult, vortex_err};

use crate::plan::{Cell, Step};

type Resume<A, T> = Box<dyn FnOnce(A) -> VortexResult<Lookup<T>> + Send>;
pub type Value = Arc<dyn Any + Send + Sync>;

/// Facts returned by a directory listing. Do not issue extra requests to fill gaps.
/// Times are Unix milliseconds and revisions are opaque host validators.
#[derive(Debug, Clone, Default)]
pub struct Entry {
    pub path: String,
    pub size: Option<u64>,
    pub modified_ms: Option<i64>,
    pub revision: Option<Vec<u8>>,
}

/// A host completes one question, then resumes the recipe. List returns full
/// paths of immediate children. Sizes are in request order, None for missing.
/// Whole permits a single GET even when the length is unknown. For Read the
/// object numbers in the cell index paths, so one Load can pull all inputs.
pub enum Lookup<T> {
    Ready(T),
    List(String, Resume<Vec<Entry>, T>),
    Sizes(Vec<String>, Resume<Vec<Option<u64>>, T>),
    Whole(
        String,
        Box<dyn FnOnce(u64) -> VortexResult<Cell<Value>> + Send>,
        Resume<Arc<Value>, T>,
    ),
    Read(Vec<String>, Cell<Value>, Resume<Arc<Value>, T>),
}

fn erase<A: Send + Sync + 'static>(cell: Cell<A>) -> Cell<Value> {
    Cell::read(cell, |a| Ok(Step::Ready(a as Value, 0)))
}

fn resume<A: Send + Sync + 'static, T>(
    next: impl FnOnce(Arc<A>) -> VortexResult<Lookup<T>> + Send + 'static,
) -> Resume<Arc<Value>, T> {
    Box::new(move |value| {
        next(
            Arc::clone(&*value)
                .downcast()
                .map_err(|_| vortex_err!("wrong lookup result type"))?,
        )
    })
}

impl<T> Lookup<T> {
    pub fn list(
        path: String,
        next: impl FnOnce(Vec<Entry>) -> VortexResult<Self> + Send + 'static,
    ) -> Self {
        Self::List(path, Box::new(next))
    }
    pub fn sizes(
        paths: Vec<String>,
        next: impl FnOnce(Vec<Option<u64>>) -> VortexResult<Self> + Send + 'static,
    ) -> Self {
        Self::Sizes(paths, Box::new(next))
    }
    pub fn whole<A: Send + Sync + 'static>(
        path: String,
        parse: impl FnOnce(u64) -> VortexResult<Cell<A>> + Send + 'static,
        next: impl FnOnce(Arc<A>) -> VortexResult<Self> + Send + 'static,
    ) -> Self {
        Self::Whole(
            path,
            Box::new(move |size| parse(size).map(erase)),
            resume(next),
        )
    }
    pub fn read<A: Send + Sync + 'static>(
        paths: Vec<String>,
        cell: Cell<A>,
        next: impl FnOnce(Arc<A>) -> VortexResult<Self> + Send + 'static,
    ) -> Self {
        Self::Read(paths, erase(cell), resume(next))
    }
}
