//! Per-scan devices. Supply the issue clock's epoch and a nonblocking callback
//! that enqueues a packet and signals the I/O owner once. Drop the device at
//! scan end. Keep the return path alive until the last callback goes away.
//!
//! Use the default token with seam::Device. For fetch::Reads use the same
//! devices with Flight and submit_flights until the seam owns the drop guard.

use std::ops::Range;
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use vortex_buffer::{Alignment, ByteBuffer};
use scandal_next_core::fetch::Flight;
use scandal_next_core::seam::{Buffer, Device, Read, Source, Span};

#[cfg(unix)]
mod local;
mod remote;
#[cfg(all(test, unix))]
mod tests;

#[cfg(unix)]
pub use local::Local;
pub use remote::Remote;
use object_store::{ObjectMeta, ObjectStore};
use tokio::runtime::Handle;

#[derive(Debug, Clone)]
pub enum Error {
    Missing,
    Cancelled,
    Dropped,
    InvalidResponse,
    File(Arc<std::io::Error>),
    Store(Arc<object_store::Error>),
}

#[derive(Debug, Clone)]
pub struct Data(Storage);

#[derive(Debug, Clone)]
enum Storage {
    File(Arc<Vec<u8>>, Range<usize>),
    Store(Bytes),
}

impl AsRef<[u8]> for Data {
    fn as_ref(&self) -> &[u8] {
        match &self.0 {
            Storage::File(data, range) => &data[range.clone()],
            Storage::Store(bytes) => bytes,
        }
    }
}

impl From<Data> for ByteBuffer {
    fn from(data: Data) -> Self {
        match data.0 {
            Storage::Store(bytes) => bytes.into(),
            Storage::File(..) => Bytes::from_owner(data).into(),
        }
    }
}

impl Buffer for Data {
    fn len(&self) -> usize { self.as_ref().len() }

    fn slice(&self, range: Range<usize>) -> Self {
        match &self.0 {
            Storage::File(data, r) => {
                assert!(range.start <= range.end && range.end <= r.len());
                Self(Storage::File(data.clone(), r.start + range.start..r.start + range.end))
            }
            Storage::Store(bytes) => Self(Storage::Store(bytes.slice(range))),
        }
    }

    fn concat(parts: &[Self]) -> Self {
        let mut bytes = Vec::with_capacity(parts.iter().map(Self::len).sum());
        for part in parts { bytes.extend_from_slice(part.as_ref()); }
        Self(Storage::Store(bytes.into()))
    }
}

pub struct Landing {
    pub result: Result<Data, Error>,
    pub now_ns: u64,
}

/// Local I/O fills a parallel array and returns the original token allocation.
pub struct Packet<T> {
    reads: Vec<T>,
    results: Vec<Landing>,
}

impl<T> Packet<T> {
    pub fn len(&self) -> usize { self.reads.len() }
    pub fn is_empty(&self) -> bool { self.reads.is_empty() }
}

impl<T> IntoIterator for Packet<T> {
    type Item = (T, Landing);
    type IntoIter = std::iter::Zip<std::vec::IntoIter<T>, std::vec::IntoIter<Landing>>;

    fn into_iter(self) -> Self::IntoIter {
        self.reads.into_iter().zip(self.results)
    }
}

impl<T> FromIterator<(T, Landing)> for Packet<T> {
    fn from_iter<I: IntoIterator<Item = (T, Landing)>>(iter: I) -> Self {
        let (reads, results) = iter.into_iter().unzip();
        Self { reads, results }
    }
}

type Return<T> = Arc<dyn Fn(Packet<T>) + Send + Sync>;

fn now(epoch: Instant) -> u64 {
    epoch.elapsed().as_nanos().try_into().unwrap_or(u64::MAX)
}

/// The two owned tokens available from the core.
pub trait Token: Send + 'static {
    fn span(&self) -> &Span;
}

impl Token for Read {
    fn span(&self) -> &Span { &self.span }
}

impl Token for Flight {
    fn span(&self) -> &Span { &self.span }
}
