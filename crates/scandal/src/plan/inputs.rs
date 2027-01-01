//! Lower each request to the resolver's flat list and bind the result in
//! the same traversal. Only a trailing group can grow on a restart.
//!
//! The optional prefix bits distinguish absent inputs even when adjacent
//! cells have the same type. A sparse descriptor list instead keeps its
//! shape inside the parser. Shared codecs need only the inline bits.

use std::marker::PhantomData;
use std::sync::Arc;

use smallvec::SmallVec;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_ensure};

use super::{AnyCell, Cell, Value, sealed};

/// Bytes of one object. The host maps object ids to files.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Span {
    pub object: u32,
    pub offset: u64,
    pub len: u32,
}

impl Span {
    /// A suffix request can obtain the trailer and object size together.
    /// Cover the largest supported terminal record in one request.
    /// Vortex bounds postscript plus EOF by u16::MAX. Lance and Parquet
    /// end with shorter fixed pointers. The pointed-to metadata can follow.
    pub const TRAILER_BYTES: u64 = u16::MAX as u64;

    /// Share one exposed wait across independent file opens. Only a
    /// complete suffix to byte zero guarantees no further data trip.
    pub fn first(object: u32, size: u64, files: usize, link: scandal_core::Estimate) -> Self {
        let tail = Self::trailer(object, size);
        let files = files.max(1) as u64;
        let queued = (files - 1).saturating_mul(u64::from(tail.len));
        let room = link.round_trip_bytes().saturating_sub(queued) / files;
        if tail.offset <= room
            && let Ok(len) = u32::try_from(size)
        {
            Self {
                object,
                offset: 0,
                len,
            }
        } else {
            tail
        }
    }

    /// Initial suffix for a trailer pointing to independently readable metadata.
    pub fn trailer(object: u32, size: u64) -> Self {
        let len = size.min(Self::TRAILER_BYTES);
        Self {
            object,
            offset: size - len,
            len: len as u32,
        }
    }
}

/// The one way format code asks for more. The function runs again with every input so far, in the
/// order they were asked for.
pub enum Step<T, R = Vec<Need>> {
    /// A value and the bytes it keeps resident, without those of values that it was given.
    Ready(T, usize),
    More(R),
}

#[derive(Clone)]
pub enum Need {
    Bytes(Span),
    /// A value shared by several users, such as a dictionary or an offset index.
    Value(Arc<dyn AnyCell>),
}

pub enum Input {
    Bytes(ByteBuffer),
    Value(Value),
}

/// The resolver's view. Interpreters must supply each input in declaration
/// order, followed by later waves in the order requested.
pub struct Inputs<'a>(pub &'a [Input]);

/// One request. A span lends bytes, a cell supplies a shared value. Only the
/// engine binds the two, so a handle cannot be applied to another leaf.
pub trait Request: Sized + Send + Sync + 'static {
    type Result<'a>;
    #[doc(hidden)]
    fn need(self) -> Need;
    #[doc(hidden)]
    fn bind(input: &Input, _: sealed::Key) -> Self::Result<'_>;
}

impl Request for Span {
    type Result<'a> = &'a ByteBuffer;
    fn need(self) -> Need {
        Need::Bytes(self)
    }
    fn bind(input: &Input, _: sealed::Key) -> &ByteBuffer {
        let Input::Bytes(bytes) = input else {
            unreachable!("span")
        };
        bytes
    }
}

impl<T: Send + Sync + 'static> Request for Cell<T> {
    type Result<'a> = Arc<T>;
    fn need(self) -> Need {
        Need::Value(self.erase())
    }
    fn bind(input: &Input, _: sealed::Key) -> Arc<T> {
        let Input::Value(value) = input else {
            unreachable!("cell")
        };
        Arc::clone(value).downcast().expect("cell type")
    }
}

/// A buffer read directly or supplied by a shared cell.
#[derive(Clone)]
pub enum Buffer<T, B = Span> {
    Read(B),
    Shared(T),
}

impl<T: Send + Sync + 'static> Request for Buffer<Cell<T>> {
    type Result<'a> = Buffer<Arc<T>, &'a ByteBuffer>;
    fn need(self) -> Need {
        match self {
            Self::Read(span) => span.need(),
            Self::Shared(cell) => cell.need(),
        }
    }
    fn bind(input: &Input, key: sealed::Key) -> Self::Result<'_> {
        match input {
            Input::Bytes(bytes) => Buffer::Read(bytes),
            Input::Value(_) => Buffer::Shared(<Cell<T> as Request>::bind(input, key)),
        }
    }
}

/// A homogeneous group of handles, including later requests from [`Step::More`].
/// Advancing binds just that handle and never clones the whole group.
#[derive(Clone)]
pub struct Handles<'a, R>(std::slice::Iter<'a, Input>, PhantomData<R>);

impl<'a, R: Request> Iterator for Handles<'a, R> {
    type Item = R::Result<'a>;
    fn next(&mut self) -> Option<Self::Item> {
        self.0.next().map(|input| R::bind(input, sealed::Key))
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }
}
impl<'a, R: Request> DoubleEndedIterator for Handles<'a, R> {
    fn next_back(&mut self) -> Option<Self::Item> {
        self.0.next_back().map(|input| R::bind(input, sealed::Key))
    }
}
impl<R: Request> ExactSizeIterator for Handles<'_, R> {}

/// A single request, a tuple, or a variable number of requests at the end.
/// A trailing Option can ask for one missing item, a Vec for batches. Prefixes are pairs, nested on the right.
/// A Vec of optional spans preserves empty descriptors for cell and array
/// callbacks. The private key keeps binding in the resolver.
pub trait Requests: Sized {
    #[doc(hidden)]
    type Layout: Send + Sync + 'static;
    #[doc(hidden)]
    const OPTIONAL: u32 = 0;
    type Bound<'a>;
    type More;
    /// The callback cannot return a second wave of requests.
    #[doc(hidden)]
    fn declare(self, out: &mut SmallVec<[Need; 2]>) -> (u32, Self::Layout);
    #[doc(hidden)]
    fn bind<'a>(
        inputs: &'a [Input],
        layout: u32,
        shape: &'a Self::Layout,
        _: sealed::Key,
    ) -> Self::Bound<'a>;
    #[doc(hidden)]
    fn more(request: Self::More, count: usize, layout: u32) -> VortexResult<Vec<Need>>;
}

impl<R: Request> Requests for R {
    type Layout = ();
    type Bound<'a> = R::Result<'a>;
    type More = std::convert::Infallible;
    fn declare(self, out: &mut SmallVec<[Need; 2]>) -> (u32, Self::Layout) {
        out.push(self.need());
        (0, ())
    }
    fn bind<'a>(inputs: &'a [Input], _: u32, _: &'a (), key: sealed::Key) -> Self::Bound<'a> {
        R::bind(&inputs[0], key)
    }
    fn more(request: Self::More, _: usize, _: u32) -> VortexResult<Vec<Need>> {
        match request {}
    }
}

impl<R: Request> Requests for Option<R> {
    type Layout = ();
    type Bound<'a> = Option<R::Result<'a>>;
    type More = R;
    fn declare(self, out: &mut SmallVec<[Need; 2]>) -> (u32, Self::Layout) {
        if let Some(r) = self {
            out.push(r.need())
        }
        (0, ())
    }
    fn bind<'a>(inputs: &'a [Input], _: u32, _: &'a (), key: sealed::Key) -> Self::Bound<'a> {
        inputs.first().map(|i| R::bind(i, key))
    }
    fn more(request: R, count: usize, _: u32) -> VortexResult<Vec<Need>> {
        vortex_ensure!(count == 0, "a populated optional input cannot request more");
        Ok(vec![request.need()])
    }
}

impl<R: Request> Requests for Vec<R> {
    type Layout = ();
    type Bound<'a> = Handles<'a, R>;
    type More = Vec<R>;
    fn declare(self, out: &mut SmallVec<[Need; 2]>) -> (u32, Self::Layout) {
        for r in self {
            out.push(r.need())
        }
        (0, ())
    }
    fn bind<'a>(inputs: &'a [Input], _: u32, _: &'a (), _: sealed::Key) -> Self::Bound<'a> {
        Handles(inputs.iter(), PhantomData)
    }
    fn more(requests: Vec<R>, _: usize, _: u32) -> VortexResult<Vec<Need>> {
        Ok(requests.into_iter().map(R::need).collect())
    }
}

/// Empty buffer descriptors occupy a position but never become dependencies.
pub struct Sparse<'a>(std::slice::Iter<'a, Option<Span>>, Handles<'a, Span>);

impl<'a> Iterator for Sparse<'a> {
    type Item = Option<&'a ByteBuffer>;
    fn next(&mut self) -> Option<Self::Item> {
        self.0
            .next()
            .map(|span| span.map(|_| self.1.next().expect("one handle per span")))
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }
}

impl Requests for Vec<Option<Span>> {
    type Layout = Self;
    type Bound<'a> = Sparse<'a>;
    type More = std::convert::Infallible;
    fn declare(self, out: &mut SmallVec<[Need; 2]>) -> (u32, Self) {
        out.extend(self.iter().flatten().copied().map(Need::Bytes));
        (0, self)
    }
    fn bind<'a>(inputs: &'a [Input], _: u32, shape: &'a Self, _: sealed::Key) -> Sparse<'a> {
        Sparse(shape.iter(), Handles(inputs.iter(), PhantomData))
    }
    fn more(request: Self::More, _: usize, _: u32) -> VortexResult<Vec<Need>> {
        match request {}
    }
}

impl<R: Request, S: Requests> Requests for (R, S) {
    type Layout = S::Layout;
    const OPTIONAL: u32 = S::OPTIONAL;
    type Bound<'a> = (R::Result<'a>, S::Bound<'a>);
    type More = S::More;
    fn declare(self, out: &mut SmallVec<[Need; 2]>) -> (u32, Self::Layout) {
        out.push(self.0.need());
        self.1.declare(out)
    }
    fn bind<'a>(
        inputs: &'a [Input],
        layout: u32,
        shape: &'a Self::Layout,
        key: sealed::Key,
    ) -> Self::Bound<'a> {
        (
            R::bind(&inputs[0], key),
            S::bind(&inputs[1..], layout, shape, key),
        )
    }
    fn more(request: S::More, count: usize, layout: u32) -> VortexResult<Vec<Need>> {
        S::more(request, count - 1, layout)
    }
}

impl<R: Request, S: Requests> Requests for (Option<R>, S) {
    type Layout = S::Layout;
    const OPTIONAL: u32 = S::OPTIONAL + 1;
    type Bound<'a> = (Option<R::Result<'a>>, S::Bound<'a>);
    type More = S::More;
    fn declare(self, out: &mut SmallVec<[Need; 2]>) -> (u32, Self::Layout) {
        let present = self.0.is_some();
        self.0.declare(out);
        const { assert!(Self::OPTIONAL <= u32::BITS) }
        let (bits, shape) = self.1.declare(out);
        ((bits << 1) | u32::from(present), shape)
    }
    fn bind<'a>(
        inputs: &'a [Input],
        layout: u32,
        shape: &'a Self::Layout,
        key: sealed::Key,
    ) -> Self::Bound<'a> {
        let (head, tail) = inputs.split_at((layout & 1) as usize);
        (
            head.first().map(|i| R::bind(i, key)),
            S::bind(tail, layout >> 1, shape, key),
        )
    }
    fn more(request: S::More, count: usize, layout: u32) -> VortexResult<Vec<Need>> {
        S::more(request, count - (layout & 1) as usize, layout >> 1)
    }
}

pub(super) fn erase<T, R: Requests>(
    step: Step<T, R::More>,
    count: usize,
    layout: u32,
) -> VortexResult<Step<T>> {
    Ok(match step {
        Step::Ready(value, weight) => Step::Ready(value, weight),
        Step::More(needs) => Step::More(R::more(needs, count, layout)?),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn suffixes_share_one_exposed_wait() {
        let link = scandal_core::Estimate {
            latency_ns: 30_000_000,
            bytes_per_s: 100 << 20,
        };
        let size = 1 << 20;
        assert_eq!(Span::first(0, size, 1, link).offset, 0);
        assert_eq!(Span::first(0, size, 10_000, link), Span::trailer(0, size));
        for files in [1, 2, 3, 4, 100, 10_000] {
            let extra = Span::first(0, size, files, link).len - Span::trailer(0, size).len;
            assert!(u64::from(extra) * files as u64 <= link.round_trip_bytes());
        }
        let huge = 1 << 36;
        assert_eq!(Span::first(0, huge, 1, link), Span::trailer(0, huge));
    }

    #[test]
    fn populated_option_rejects_more() {
        let span = Span {
            object: 0,
            offset: 0,
            len: 1,
        };
        for initial in [None, Some(span)] {
            let cell = Cell::<()>::read((None::<Span>, (span, initial)), move |(_, (_, extra))| {
                Ok(Step::More(if extra.is_none() {
                    span
                } else {
                    Span { offset: 1, ..span }
                }))
            })
            .erase();
            let bytes = [
                Input::Bytes(ByteBuffer::zeroed(1)),
                Input::Bytes(ByteBuffer::zeroed(1)),
            ];
            if initial.is_none() {
                assert!(matches!(
                    cell.parse(&Inputs(&bytes[..1])),
                    Ok(Step::More(_))
                ));
            }
            assert!(
                cell.parse(&Inputs(&bytes)).is_err(),
                "accepted an invisible continuation"
            );
        }
    }
}
