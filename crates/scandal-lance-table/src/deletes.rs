//! Fragment-local deletion files. Keep row offsets in their original physical
//! domain until the engine intersects them with surviving candidates.

use std::io::Cursor;
use std::sync::{Arc, OnceLock};

use crate::MessageRead;
use arrow_array::{Array, UInt32Array};
use arrow_ipc::reader::FileReader;
use futures::future::BoxFuture;
use lance_table::format::{DeletionFile, DeletionFileType};
use lance_table::io::deletion::relative_deletion_file_path;
use roaring::{RoaringBitmap, RoaringTreemap};
use scandal::format::FooterLayout;
use scandal::io::ObjectSpec;
use scandal::plan::{DeleteSource, IoContext, PreloadedDeletes, RowSet};
use tokio::sync::OnceCell;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

/// Fragment-scoped descriptor for a Lance deletion file. Holds only immutable
/// metadata (`OnceLock`) across scans; each expansion binds its own `Deletes`
/// with a fresh `OnceCell` so pending waits are never shared across schedulers.
#[derive(Debug)]
pub(super) struct DeletesSpec {
    object: ObjectSpec,
    kind: DeletionFileType,
    count: Option<usize>,
    rows: u64,
    cached: Arc<OnceLock<Arc<Offsets>>>,
}

#[derive(Debug)]
struct Deletes {
    object: ObjectSpec,
    kind: DeletionFileType,
    count: Option<usize>,
    rows: u64,
    cached: Arc<OnceLock<Arc<Offsets>>>,
    in_flight: OnceCell<Arc<Offsets>>,
}

#[derive(Debug)]
struct Offsets(RowSet);

impl DeletesSpec {
    pub(super) fn new(
        fragment: u64,
        file: &DeletionFile,
        rows: u64,
        resolve: &impl Fn(&str, Option<u64>) -> VortexResult<ObjectSpec>,
    ) -> VortexResult<Self> {
        vortex_ensure!(
            file.base_id.is_none(),
            "external Lance deletion base unsupported"
        );
        let path = relative_deletion_file_path(fragment, file);
        Ok(Self {
            object: resolve(&path, None)?,
            kind: file.file_type.clone(),
            count: file.num_deleted_rows,
            rows,
            cached: Arc::new(OnceLock::new()),
        })
    }

    pub(super) fn bind(&self) -> Arc<dyn DeleteSource> {
        Arc::new(Deletes {
            object: self.object.clone(),
            kind: self.kind.clone(),
            count: self.count,
            rows: self.rows,
            cached: Arc::clone(&self.cached),
            in_flight: OnceCell::new(),
        })
    }
}

impl Deletes {
    fn decode(kind: DeletionFileType, bytes: &[u8]) -> VortexResult<RowSet> {
        let bitmap = match kind {
            DeletionFileType::Bitmap => RoaringBitmap::deserialize_from(bytes)?,
            DeletionFileType::Array => {
                let mut reader = FileReader::try_new(Cursor::new(bytes), None)
                    .map_err(|e| vortex_err!("Lance deletion IPC: {e}"))?;
                let batch = reader
                    .next()
                    .ok_or_else(|| vortex_err!("empty Lance deletion file"))?
                    .map_err(|e| vortex_err!("Lance deletion batch: {e}"))?;
                vortex_ensure!(
                    reader.next().is_none()
                        && batch.num_columns() == 1
                        && batch.schema().field(0).name() == "row_id",
                    "invalid Lance deletion file"
                );
                let offsets = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<UInt32Array>()
                    .ok_or_else(|| vortex_err!("expected UInt32 Lance deletion offsets"))?;
                vortex_ensure!(offsets.null_count() == 0, "null Lance deletion offset");
                offsets.values().iter().copied().collect()
            }
        };
        RowSet::from_roaring(RoaringTreemap::from_bitmaps([(0, bitmap)]))
    }

    fn validate(&self, offsets: &RowSet) -> VortexResult<()> {
        vortex_ensure!(
            offsets
                .bounds()
                .is_none_or(|bounds| bounds.end <= self.rows)
                && self.count.is_none_or(|n| n as u64 == offsets.len()),
            "Lance deletion offsets disagree with fragment"
        );
        Ok(())
    }

    async fn load(&self, io: &mut IoContext<'_>) -> VortexResult<Arc<Offsets>> {
        if let Some(offsets) = self.cached.get() {
            return Ok(Arc::clone(offsets));
        }
        let loaded = self
            .in_flight
            .get_or_try_init(|| async {
                if let Some(offsets) = self.cached.get() {
                    return VortexResult::Ok(Arc::clone(offsets));
                }
                let retain = io
                    .scheduler()
                    .budget()
                    .is_none_or(|b| b.allows_file_retention());
                let id = io.bind_object(&self.object)?;
                let key = &self.object.identity;
                let offsets = if let Some(offsets) = io.metadata_cache().get::<Offsets>(key) {
                    offsets
                } else {
                    let size = self
                        .object
                        .object_len_bytes
                        .or_else(|| io.scheduler().object_len(id));
                    let tail = io
                        .read_footer_tail(
                            id,
                            FooterLayout::Transfer { minimum: 1 },
                            size,
                            size.and_then(|n| u32::try_from(n).ok()),
                        )
                        .await?;
                    let len = io
                        .scheduler()
                        .object_len(id)
                        .ok_or_else(|| vortex_err!("unknown deletion length"))?;
                    let kind = self.kind.clone();
                    let rows = io
                        .resolve_decode(move |_| {
                            MessageRead::new(id, len, tail.into_bytes(), 0..len, move |bytes| {
                                Self::decode(kind, &bytes)
                            })
                        })
                        .await?;
                    io.metadata_cache()
                        .get_or_insert_with(key, || Arc::new(Offsets(rows)))
                };
                self.validate(&offsets.0)?;
                if retain {
                    Ok(Arc::clone(self.cached.get_or_init(|| offsets)))
                } else {
                    Ok(offsets)
                }
            })
            .await?;
        Ok(Arc::clone(loaded))
    }
}

impl DeleteSource for Deletes {
    fn is_reusable_metadata(&self) -> bool {
        true
    }

    fn preloaded(&self) -> PreloadedDeletes<'_> {
        match self.cached.get().or_else(|| self.in_flight.get()) {
            Some(offsets) => PreloadedDeletes::Excluded(&offsets.0),
            None => PreloadedDeletes::Lazy,
        }
    }

    fn fetch_deleted<'a>(
        &'a self,
        surviving: &'a RowSet,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<RowSet>> {
        Box::pin(async move {
            let offsets = self.load(io).await?;
            let surviving = surviving.clone();
            io.compute(move |_| Ok(offsets.0.intersect(&surviving)))
                .await
        })
    }
}
