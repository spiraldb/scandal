//! Path resolution before a scan. All byte dependencies are ordinary cells.
pub use crate::plan::Value;
use crate::scan::LinkEstimate;
use std::sync::Arc;

use vortex_error::{VortexResult, vortex_err};

use crate::plan::{Cell, Step};

type Resume<A, T> = Box<dyn FnOnce(A) -> VortexResult<Lookup<T>> + Send>;
pub type Parser = Box<dyn FnOnce(u64, LinkEstimate) -> VortexResult<Cell<Value>> + Send>;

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
    Whole(String, Parser, Resume<Arc<Value>, T>),
    Read(Vec<String>, Cell<Value>, Resume<Arc<Value>, T>, bool),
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
    /// Transform the final result while preserving the host's questions.
    pub fn map<U>(self, f: impl FnOnce(T) -> U + Send + 'static) -> Lookup<U>
    where
        T: 'static,
        U: 'static,
    {
        match self {
            Self::Ready(value) => Lookup::Ready(f(value)),
            Self::List(path, next) => Lookup::List(path, Box::new(move |a| Ok(next(a)?.map(f)))),
            Self::Sizes(paths, next) => {
                Lookup::Sizes(paths, Box::new(move |a| Ok(next(a)?.map(f))))
            }
            Self::Whole(path, parse, next) => {
                Lookup::Whole(path, parse, Box::new(move |a| Ok(next(a)?.map(f))))
            }
            Self::Read(paths, cell, next, immutable) => Lookup::Read(
                paths,
                cell,
                Box::new(move |a| Ok(next(a)?.map(f))),
                immutable,
            ),
        }
    }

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
        Self::whole_with_link(path, move |size, _| parse(size), next)
    }
    /// Use the estimate of the object being parsed, including discovery observations.
    pub fn whole_with_link<A: Send + Sync + 'static>(
        path: String,
        parse: impl FnOnce(u64, LinkEstimate) -> VortexResult<Cell<A>> + Send + 'static,
        next: impl FnOnce(Arc<A>) -> VortexResult<Self> + Send + 'static,
    ) -> Self {
        Self::Whole(
            path,
            Box::new(move |size, link| parse(size, link).map(erase)),
            resume(next),
        )
    }
    pub fn read<A: Send + Sync + 'static>(
        paths: Vec<String>,
        cell: Cell<A>,
        next: impl FnOnce(Arc<A>) -> VortexResult<Self> + Send + 'static,
    ) -> Self {
        Self::Read(paths, erase(cell), resume(next), false)
    }
    /// Each path permanently identifies its content in this store.
    pub fn read_immutable<A: Send + Sync + 'static>(
        paths: Vec<String>,
        cell: Cell<A>,
        next: impl FnOnce(Arc<A>) -> VortexResult<Self> + Send + 'static,
    ) -> Self {
        Self::Read(paths, erase(cell), resume(next), true)
    }
}

/// Keep the last metadata handle for empty snapshots and deferred plans.
pub trait Host {
    type Metadata;
    fn list(&self, path: &str) -> VortexResult<Vec<Entry>>;
    fn sizes(&self, paths: &[String]) -> VortexResult<Vec<Option<u64>>>;
    fn whole(&self, path: String, parse: Parser) -> VortexResult<(Arc<Value>, Self::Metadata)>;
    fn read(
        &self,
        paths: Vec<String>,
        cell: Cell<Value>,
        immutable: bool,
    ) -> VortexResult<(Arc<Value>, Self::Metadata)>;
}

pub trait AsyncHost {
    type Metadata;
    fn list(&self, path: &str) -> impl Future<Output = VortexResult<Vec<Entry>>> + Send;
    fn sizes(
        &self,
        paths: &[String],
    ) -> impl Future<Output = VortexResult<Vec<Option<u64>>>> + Send;
    fn whole(
        &self,
        path: String,
        parse: Parser,
    ) -> impl Future<Output = VortexResult<(Arc<Value>, Self::Metadata)>> + Send;
    fn read(
        &self,
        paths: Vec<String>,
        cell: Cell<Value>,
        immutable: bool,
    ) -> impl Future<Output = VortexResult<(Arc<Value>, Self::Metadata)>> + Send;
}

impl<T> Lookup<T> {
    pub fn run<H: Host>(mut self, host: &H) -> VortexResult<(T, Option<H::Metadata>)> {
        let mut last = None;
        loop {
            self = match self {
                Self::Ready(v) => return Ok((v, last)),
                Self::List(path, next) => next(host.list(&path)?)?,
                Self::Sizes(paths, next) => next(host.sizes(&paths)?)?,
                Self::Whole(path, parse, next) => {
                    let (v, m) = host.whole(path, parse)?;
                    last = Some(m);
                    next(v)?
                }
                Self::Read(paths, cell, next, immutable) => {
                    let (v, m) = host.read(paths, cell, immutable)?;
                    last = Some(m);
                    next(v)?
                }
            };
        }
    }
    pub async fn run_async<H: AsyncHost>(
        mut self,
        host: &H,
    ) -> VortexResult<(T, Option<H::Metadata>)> {
        let mut last = None;
        loop {
            self = match self {
                Self::Ready(v) => return Ok((v, last)),
                Self::List(path, next) => next(host.list(&path).await?)?,
                Self::Sizes(paths, next) => next(host.sizes(&paths).await?)?,
                Self::Whole(path, parse, next) => {
                    let (v, m) = host.whole(path, parse).await?;
                    last = Some(m);
                    next(v)?
                }
                Self::Read(paths, cell, next, immutable) => {
                    let (v, m) = host.read(paths, cell, immutable).await?;
                    last = Some(m);
                    next(v)?
                }
            };
        }
    }
}
