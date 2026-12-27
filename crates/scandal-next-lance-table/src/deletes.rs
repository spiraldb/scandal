//! Physical row offsets local to one fragment.
use std::io::Cursor;

use arrow_array::{Array, UInt32Array};
use arrow_ipc::reader::FileReader;
use lance_table::format::{DeletionFile, DeletionFileType};
use roaring::{RoaringBitmap, RoaringTreemap};
use scandal::kernel::RowSet;
use scandal_next::plan::{Cell, Span, Step};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

pub fn cell(file: &DeletionFile, rows: u64, span: Span) -> Cell<RowSet> {
    let (kind, count) = (file.file_type.clone(), file.num_deleted_rows);
    let codec = usize::from(matches!(kind, DeletionFileType::Array));
    let parsed = Cell::read(span, move |bytes| {
        let bitmap = match kind {
            DeletionFileType::Bitmap => RoaringBitmap::deserialize_from(&bytes[..])?,
            DeletionFileType::Array => arrow(bytes)?,
        };
        let weight = bitmap.serialized_size();
        let set = RowSet::from_roaring(RoaringTreemap::from_bitmaps([(0, bitmap)]))?;
        Ok(Step::Ready(set, weight))
    })
    .keyed_range::<DeletionFile>(span, codec);
    Cell::read(parsed, move |set| {
        vortex_ensure!(
            set.bounds().is_none_or(|r| r.end <= rows)
                && count.is_none_or(|n| n as u64 == set.len()),
            "invalid Lance deletion offsets"
        );
        Ok(Step::Ready(set.as_ref().clone(), 0))
    })
}

fn arrow(bytes: &[u8]) -> VortexResult<RoaringBitmap> {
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
    Ok(offsets.values().iter().copied().collect())
}
