use std::ops::Range;
use std::sync::Arc;

use scandal_next::plan::{Bound, Buffer, Object, Requests, Span, Step};
use scandal_next::scan::{Config, Engine};
use vortex_array::ArrayRef;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use crate::{Cell, ZoneTable};

/// A numbered source in the host's immutable object table.
#[derive(Clone, Copy, Debug)]
pub struct File {
    pub object: u32,
    pub len: u64,
}

impl File {
    pub fn bytes(self, range: Range<u64>) -> VortexResult<Bytes> {
        vortex_ensure!(
            range.start <= range.end && range.end <= self.len,
            "object {} range {range:?} outside 0..{}",
            self.object,
            self.len
        );
        let len = u32::try_from(range.end - range.start)
            .map_err(|_| vortex_err!("object {} range {range:?} is too large. Split it into ranges of at most u32::MAX bytes", self.object))?;
        Ok(if len == 0 {
            Bytes::from(ByteBuffer::empty())
        } else {
            Bytes(Buffer::Read(Span {
                object: self.object,
                offset: range.start,
                len,
            }))
        })
    }

    /// Host defaults for a scan. List immutable objects in slot order, starting at zero.
    pub fn config(session: VortexSession, files: &[(File, &[u8], &[u8])]) -> VortexResult<Config> {
        let mut config = Config::new(session);
        config.engine = Engine::Cursor;
        for &(file, name, revision) in files {
            let slot = config.objects.len();
            vortex_ensure!(
                file.object as usize == slot,
                "object {} in slot {slot}. List files in object order starting at zero",
                file.object
            );
            config.objects.push(Object {
                name: name.into(),
                revision: revision.into(),
            });
        }
        Ok(config)
    }
}

/// An exact range or a slice returned by a previous parse.
pub struct Bytes(pub(crate) Buffer<Cell<ByteBuffer>>);

impl From<ByteBuffer> for Bytes {
    fn from(b: ByteBuffer) -> Self {
        Self(Buffer::Shared(known(b)))
    }
}

impl From<Cell<ByteBuffer>> for Bytes {
    fn from(b: Cell<ByteBuffer>) -> Self {
        Self(Buffer::Shared(b))
    }
}

/// Only value types may opt in. Handles and child descriptions are not literals.
pub trait Literal: Send + Sync + 'static {}
impl Literal for ArrayRef {}
impl Literal for ByteBuffer {}
impl Literal for ZoneTable {}
impl Literal for bool {}
impl Literal for u32 {}
impl Literal for u64 {}
impl Literal for String {}

pub fn known<T: Literal>(value: T) -> Cell<T> {
    Cell::ready(value)
}

/// Typed inputs retain their shape until the engine binds them.
pub trait Input: Send + Sync + 'static {
    type Raw: Requests;
    type Value;
    const PAYLOAD: bool = false;
    fn lower(self) -> Self::Raw;
    fn value(raw: Bound<'_, Self::Raw>) -> Self::Value;
}

impl Input for Bytes {
    type Raw = Buffer<Cell<ByteBuffer>>;
    type Value = ByteBuffer;
    const PAYLOAD: bool = true;
    fn lower(self) -> Self::Raw {
        self.0
    }
    fn value(raw: Bound<'_, Self::Raw>) -> ByteBuffer {
        match raw {
            Buffer::Read(b) => b.clone(),
            Buffer::Shared(b) => b.as_ref().clone(),
        }
    }
}

impl<T: Send + Sync + 'static> Input for Cell<T> {
    type Raw = Self;
    type Value = Arc<T>;
    fn lower(self) -> Self {
        self
    }
    fn value(raw: Bound<'_, Self>) -> Arc<T> {
        raw
    }
}

impl<A: Input, B: Input> Input for (A, B)
where
    A::Raw: scandal_next::plan::Request
        + for<'a> Requests<Bound<'a> = <A::Raw as scandal_next::plan::Request>::Result<'a>>,
{
    type Raw = (A::Raw, B::Raw);
    type Value = (A::Value, B::Value);
    fn lower(self) -> Self::Raw {
        (self.0.lower(), self.1.lower())
    }
    fn value(raw: Bound<'_, Self::Raw>) -> Self::Value {
        (A::value(raw.0), B::value(raw.1))
    }
}

/// Keep the operands visible until we know if this is a cell, a leaf or a route.
pub struct Parse<I: Input, T> {
    pub(crate) input: I,
    pub(crate) read: Box<dyn Fn(I::Value) -> VortexResult<T> + Send + Sync>,
    pub(crate) weight: Box<dyn Fn(&T) -> usize + Send + Sync>,
}

pub fn parse<I: Input, T>(
    input: I,
    f: impl Fn(I::Value) -> VortexResult<T> + Send + Sync + 'static,
) -> Parse<I, T> {
    Parse {
        input,
        read: Box::new(f),
        weight: Box::new(|v| size_of_val(v)),
    }
}

impl<I: Input, T: Send + Sync + 'static> Parse<I, T> {
    /// Charge allocations outside the scan allocator, excluding shared inputs.
    pub fn weighing(mut self, weight: impl Fn(&T) -> usize + Send + Sync + 'static) -> Self {
        self.weight = Box::new(weight);
        self
    }

    /// Materialize the declaration once before handing clones to different consumers.
    pub fn cell(self) -> Cell<T> {
        Cell::read(self.input.lower(), move |raw| {
            let value = (self.read)(I::value(raw))?;
            let weight = (self.weight)(&value);
            Ok(Step::Ready(value, weight))
        })
    }
}
