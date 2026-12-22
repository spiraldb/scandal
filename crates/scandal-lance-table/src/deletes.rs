//! Fragment-local deletion files. Keep row offsets in their original physical
//! domain until the engine intersects them with surviving candidates.

use std::io::Cursor;
use std::sync::Arc;

use crate::read_prefix;
use arrow_array::{Array, UInt32Array};
use arrow_ipc::reader::FileReader;
use bytes::Buf;
use futures::future::BoxFuture;
use lance_table::format::{DeletionFile, DeletionFileType};
use lance_table::io::deletion::relative_deletion_file_path;
use roaring::{RoaringBitmap, RoaringTreemap};
use scandal::format::FooterLayout;
use scandal::io::ObjectSpec;
use scandal::plan::{DeleteSource, IoContext, RowSet};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

#[derive(Debug)]
pub(super) struct Deletes {
    object: ObjectSpec,
    kind: DeletionFileType,
    count: Option<usize>,
    rows: u64,
}

struct Offsets(RowSet);

impl Deletes {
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
        })
    }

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

    async fn load(&self, io: &mut IoContext<'_>) -> VortexResult<Arc<Offsets>> {
        let id = io.bind_object(&self.object)?;
        let key = &self.object.identity;
        if let Some(offsets) = io.metadata_cache().get::<Offsets>(key) {
            return Ok(offsets);
        }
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
        let prefix = read_prefix(io, id, 0, len, tail.len()).await?;
        let kind = self.kind.clone();
        let rows = io
            .compute(move |_| {
                if let Some(prefix) = prefix {
                    let mut bytes = prefix.as_ref().chain(tail.as_ref());
                    Self::decode(kind, &bytes.copy_to_bytes(bytes.remaining()))
                } else {
                    Self::decode(kind, &tail)
                }
            })
            .await?;
        Ok(io
            .metadata_cache()
            .get_or_insert_with(key, || Arc::new(Offsets(rows))))
    }
}

impl DeleteSource for Deletes {
    fn is_reusable_metadata(&self) -> bool {
        true
    }

    fn fetch_deleted<'a>(
        &'a self,
        surviving: &'a RowSet,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<RowSet>> {
        Box::pin(async move {
            let offsets = self.load(io).await?;
            vortex_ensure!(
                offsets
                    .0
                    .bounds()
                    .is_none_or(|bounds| bounds.end <= self.rows)
                    && self.count.is_none_or(|n| n as u64 == offsets.0.len()),
                "Lance deletion offsets disagree with fragment"
            );
            Ok(offsets.0.intersect(surviving))
        })
    }
}
