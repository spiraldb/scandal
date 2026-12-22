//! A data file's deletes: a lazily fetched Puffin deletion vector, or host-supplied positional
//! deletes.

use std::sync::{Arc, OnceLock};

use futures::future::BoxFuture;
use scandal::io::{ByteRead, FetchPriority, ObjectSpec, ReadTarget};
use scandal::plan::{DeleteSource, IoContext, PreloadedDeletes, RowSet};
use tokio::sync::OnceCell;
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
    /// is read at most once per data file however many queries scan it, while an expansion-scoped
    /// `OnceCell` deduplicates concurrent splits on the first scan without cross-scheduler waits.
    pub(super) fn source(
        &self,
        dv: &Arc<OnceLock<Arc<RowSet>>>,
        rows: u64,
        cardinality: Option<u64>,
    ) -> Arc<dyn DeleteSource> {
        match self {
            Self::PuffinDv(location) => Arc::new(LazyPuffinDv {
                location: location.clone(),
                rows,
                cardinality,
                cached: Arc::clone(dv),
                in_flight: OnceCell::new(),
            }),
            Self::Positional(source) => Arc::clone(source),
        }
    }
}

/// A [`DeleteSource`] that reads and parses its Puffin deletion vector on first use.
#[derive(Debug)]
struct LazyPuffinDv {
    location: PuffinDvLocation,
    cached: Arc<OnceLock<Arc<RowSet>>>,
    in_flight: OnceCell<Arc<RowSet>>,
    rows: u64,
    cardinality: Option<u64>,
}

impl LazyPuffinDv {
    /// The whole vector, read once through `io` across concurrent splits of this expansion
    /// and reused zero-copy (`Arc<RowSet>`) across subsequent splits and warm scans.
    async fn deleted(&self, io: &mut IoContext<'_>) -> VortexResult<Arc<RowSet>> {
        if let Some(deleted) = self.cached.get() {
            return Ok(Arc::clone(deleted));
        }
        let loaded = self
            .in_flight
            .get_or_try_init(|| async {
                if let Some(deleted) = self.cached.get() {
                    return VortexResult::Ok(Arc::clone(deleted));
                }
                let parsed = Arc::new(self.fetch(io).await?);
                Ok(Arc::clone(self.cached.get_or_init(|| parsed)))
            })
            .await?;
        Ok(Arc::clone(loaded))
    }

    async fn fetch(&self, io: &mut IoContext<'_>) -> VortexResult<RowSet> {
        let location = &self.location;
        let object = io.bind_object(&location.object)?;
        let target = ReadTarget {
            object,
            read: ByteRead::Range {
                byte_offset: location.offset,
                len_bytes: location.length,
                alignment: Alignment::new(1),
            },
        };
        let mut handles = io
            .submit_fetch([target], FetchPriority::Pioneer)
            .wait()
            .await?;
        let handle = handles
            .pop()
            .ok_or_else(|| vortex_err!("Puffin deletion vector read returned no buffer"))?;
        let (rows, cardinality) = (self.rows, self.cardinality);
        io.compute(move |_| {
            let blob = handle
                .as_host_opt()
                .ok_or_else(|| vortex_err!("Puffin deletion vector read into device memory"))?;
            PuffinDv::parse_for_file(blob.as_slice(), rows, cardinality)
        })
        .await
    }
}

impl DeleteSource for LazyPuffinDv {
    fn is_reusable_metadata(&self) -> bool {
        true
    }

    fn preloaded(&self) -> PreloadedDeletes<'_> {
        match self.cached.get().or_else(|| self.in_flight.get()) {
            Some(deleted) => PreloadedDeletes::Excluded(deleted.as_ref()),
            None => PreloadedDeletes::Lazy,
        }
    }

    fn fetch_deleted<'a>(
        &'a self,
        surviving: &'a RowSet,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<RowSet>> {
        Box::pin(async move {
            let deleted = self.deleted(io).await?;
            let surviving = surviving.clone();
            io.compute(move |_| Ok(deleted.intersect(&surviving))).await
        })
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
