//! What a cursor, its host and the device that reads for it exchange.
use std::fmt::Debug;
use std::ops::Range;
use std::sync::Arc;

mod device;
mod id;

pub use device::{Read, Taken};
pub(crate) use device::{Route, Reply};
pub use id::{Name, Source, Span};

/// The types a core never looks into. Written by the engine, on a unit type.
pub trait Kinds: Copy + Debug + Send + Sync + 'static {
    /// What a take fails with.
    type Error: Clone + Debug + Send + Sync + 'static;
    type Bytes: Buffer;
}

/// Landed bytes. A core cuts one read into the spans that asked for it and joins spans that
/// cross reads; an implementation decides whether that copies.
pub trait Buffer: Clone + Send + Sync + 'static {
    /// The bytes of an empty span.
    fn empty() -> Self {
        Self::concat(&[])
    }
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    fn slice(&self, range: Range<usize>) -> Self;
    fn concat(parts: &[Self]) -> Self;
}

impl Buffer for Arc<[u8]> {
    fn len(&self) -> usize {
        <[u8]>::len(self)
    }

    fn slice(&self, range: Range<usize>) -> Self {
        self[range].into()
    }

    fn concat(parts: &[Self]) -> Self {
        parts.iter().flat_map(|part| part.iter().copied()).collect()
    }
}

/// Why a scan ended early. The first is the format's or the device's. The rest are the core's.
#[derive(Clone, Debug)]
pub enum Failure<K: Kinds> {
    Format(K::Error),
    /// The device gave fewer or more bytes than the span.
    Short(Span),
    /// The device let go of a read.
    Dropped(Span),
    /// All work ended with rows open.
    Lost(Range<u64>),
    Cancelled,
}
