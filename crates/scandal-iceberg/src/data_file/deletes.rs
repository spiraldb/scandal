//! A data file's deletes: a lazily fetched Puffin deletion vector, or host-supplied positional
//! deletes.

use std::future::poll_fn;
use std::sync::{Arc, OnceLock};
use std::task::Poll;

use futures::future::BoxFuture;
use scandal::io::{ByteRead, ObjectSpec, Priority, ReadBatchBuilder, ReadBatchStep, ReadTarget};
use scandal::plan::{DeleteSource, IoCx, RowSet};
use vortex_buffer::Alignment;
use vortex_error::{VortexResult, vortex_err};

#[cfg(doc)]
use crate::PosDeleteSource;
use crate::{DeleteFileIdentity, PuffinDv};

/// Where a data file's Iceberg v3 deletion vector blob lives inside a `.puffin` file.
#[derive(Clone, Debug)]
pub struct PuffinDvLocation {
    /// The `.puffin` object; registered on each query's scheduler when the vector is first read.
    pub object: ObjectSpec,
    /// Byte offset of the blob (`[4B len][4B magic][Roaring64][4B CRC-32]`).
    pub offset: u64,
    /// Byte length of the blob.
    pub length: u32,
}

/// The rows of a data file that Iceberg deletes.
#[derive(Clone, Debug)]
pub enum IcebergDeletes {
    /// An Iceberg v3 deletion vector, fetched only when a scan of the file needs it.
    PuffinDv(PuffinDvLocation),
    /// Positional deletes the host resolved for this file (for example a [`PosDeleteSource`]
    /// over the positions its v2 delete files list), in file row ordinals.
    Positional(Arc<dyn DeleteSource>),
}

impl IcebergDeletes {
    /// The delete source for one scan of the file; a Puffin vector is shared through `dv`, so it
    /// is read at most once per data file however many queries scan it.
    pub(super) fn source(&self, dv: &Arc<OnceLock<RowSet>>) -> Arc<dyn DeleteSource> {
        match self {
            Self::PuffinDv(location) => Arc::new(LazyPuffinDv {
                location: location.clone(),
                deleted: Arc::clone(dv),
            }),
            Self::Positional(source) => Arc::clone(source),
        }
    }
}

/// A [`DeleteSource`] that reads and parses its Puffin deletion vector on first use.
#[derive(Debug)]
struct LazyPuffinDv {
    location: PuffinDvLocation,
    deleted: Arc<OnceLock<RowSet>>,
}

impl LazyPuffinDv {
    /// The whole vector, read through `io` unless an earlier scan already did.
    async fn deleted(&self, io: &mut IoCx<'_>) -> VortexResult<&RowSet> {
        if let Some(deleted) = self.deleted.get() {
            return Ok(deleted);
        }
        let blob = self.fetch(io).await?;
        // Concurrent first reads may both fetch; the first parse wins and the rest are dropped.
        Ok(self.deleted.get_or_init(|| blob))
    }

    async fn fetch(&self, io: &mut IoCx<'_>) -> VortexResult<RowSet> {
        let location = &self.location;
        let object = io.scheduler().register(location.object.clone());
        let mut builder = ReadBatchBuilder::with_capacity(1);
        let _ = builder.add_fetch(ReadTarget {
            object,
            read: ByteRead::Range {
                offset: location.offset,
                len: location.length,
                alignment: Alignment::new(1),
            },
        });
        let scheduler = Arc::clone(io.scheduler());
        let batch = io.session_mut().submit_batch(builder, Priority::Pioneer);
        scheduler.flush(io.session_mut(), None);
        let mut handles = poll_fn(|cx| match batch.poll() {
            ReadBatchStep::Ready(result) => Poll::Ready(result),
            ReadBatchStep::Blocked(waiter) => {
                if waiter.register(cx.waker().clone()) {
                    cx.waker().wake_by_ref();
                }
                Poll::Pending
            }
        })
        .await
        .map_err(|e| vortex_err!("{e}"))?;
        let handle = handles
            .pop()
            .ok_or_else(|| vortex_err!("Puffin deletion vector read returned no buffer"))?;
        let blob = handle
            .as_host_opt()
            .ok_or_else(|| vortex_err!("Puffin deletion vector read into device memory"))?;
        PuffinDv::parse(blob.as_slice())
    }
}

impl DeleteSource for LazyPuffinDv {
    fn fetch_deleted<'a>(
        &'a self,
        surviving: &'a RowSet,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<RowSet>> {
        Box::pin(async move { Ok(self.deleted(io).await?.intersect(surviving)) })
    }

    fn cache_digest(&self) -> Option<[u8; 32]> {
        let location = &self.location;
        DeleteFileIdentity::puffin_blob(
            location.object.identity.clone(),
            location.offset,
            location.length,
        )
        .digest()
    }
}
