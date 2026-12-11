//! Reading zone maps: prefetching every zoned column's stats segment at open, and decoding one
//! column's per-zone statistics on first use.

use std::future::poll_fn;
use std::sync::Arc;
use std::task::Poll;

use rustc_hash::FxHashMap;
use scandal::io::{ByteRead, ObjectId, Priority, ReadBatchBuilder, ReadBatchStep, ReadTarget};
use scandal::plan::{FieldId, IoCx};
use vortex_array::VortexSessionExecute as _;
use vortex_array::arrays::StructArray;
use vortex_array::buffer::BufferHandle;
use vortex_array::serde::SerializedArray;
use vortex_error::{VortexResult, vortex_err};
use vortex_file::Footer;
use vortex_layout::layouts::flat::Flat;
use vortex_layout::layouts::zoned::Zoned;

use super::{VortexFileMetadata, VortexZoneStatEntry};

impl VortexFileMetadata {
    /// Column `col`'s zone length and per-zone statistics, decoded from its zone map on first use;
    /// `None` when the column has no usable zone map.
    pub(super) async fn zone_stat_column(
        &self,
        col: FieldId,
        object: ObjectId,
        io: &mut IoCx<'_>,
    ) -> VortexResult<Option<(u64, Arc<[VortexZoneStatEntry]>)>> {
        if let Some(cached) = self.zone_bounds.read().get(&col) {
            return Ok(cached.clone());
        }
        let decoded = self.decode_zone_stat_column(col, object, io).await?;
        self.zone_bounds.write().insert(col, decoded.clone());
        Ok(decoded)
    }

    async fn decode_zone_stat_column(
        &self,
        col: FieldId,
        object: ObjectId,
        io: &mut IoCx<'_>,
    ) -> VortexResult<Option<(u64, Arc<[VortexZoneStatEntry]>)>> {
        let root = self.footer.layout();
        let field_layout = if root.dtype().is_struct() {
            root.slot(col.0 + 1)?
        } else if col.0 == 0 {
            Some(Arc::clone(root))
        } else {
            None
        };
        let Some(field_layout) = field_layout else {
            return Ok(None);
        };
        let Some(zone_len) = field_layout
            .as_opt::<Zoned>()
            .and_then(|z| z.zone_maps().first().map(|zm| zm.zone_len()))
            .and_then(|zl| u64::try_from(zl).ok())
            .filter(|&zl| zl > 0)
        else {
            return Ok(None);
        };
        let Some(stats_layout) = field_layout.slot(1)? else {
            return Ok(None);
        };
        let Some(flat) = stats_layout.as_opt::<Flat>() else {
            return Ok(None);
        };
        let Some(&seg_id) = stats_layout.segment_ids().first() else {
            return Ok(None);
        };
        let raw_seg_id = *seg_id;
        let Some(spec) = usize::try_from(raw_seg_id)
            .ok()
            .and_then(|i| self.footer.segment_map().get(i))
        else {
            return Ok(None);
        };
        let nzones = usize::try_from(stats_layout.row_count()).unwrap_or(0);
        if nzones == 0 {
            return Ok(None);
        }
        let handle = match self.zone_segments.get(&raw_seg_id) {
            Some(handle) => handle.clone(),
            None => {
                fetch_one(
                    io,
                    ReadTarget {
                        object,
                        read: ByteRead::Range {
                            offset: spec.offset,
                            len: spec.length,
                            alignment: spec.alignment,
                        },
                    },
                )
                .await?
            }
        };
        let parts = match flat.array_tree() {
            Some(tree) => SerializedArray::from_flatbuffer_and_segment(tree.clone(), handle)?,
            None => SerializedArray::try_from(handle)?,
        };
        let array = parts.decode(
            stats_layout.dtype(),
            nzones,
            flat.array_ctx(),
            &self.session,
        )?;
        let mut ctx = self.session.create_execution_ctx();
        let stats = array.execute::<StructArray>(&mut ctx)?;
        let entries =
            VortexZoneStatEntry::decode_all(&stats, nzones, field_layout.dtype(), &mut ctx)?;
        Ok(Some((zone_len, Arc::from(entries))))
    }

    /// Reads the zone-map segment of every zoned top-level column in one batch.
    pub(super) async fn prefetch_zone_segments(
        footer: &Footer,
        object: ObjectId,
        io: &mut IoCx<'_>,
    ) -> VortexResult<FxHashMap<u32, BufferHandle>> {
        let root = footer.layout();
        let mut wanted: Vec<(u32, ReadTarget)> = Vec::new();
        for idx in 0..root.nslots().saturating_sub(1) {
            let Some(field_layout) = root.slot(idx + 1)? else {
                continue;
            };
            if field_layout.as_opt::<Zoned>().is_none() {
                continue;
            }
            let Some(stats_layout) = field_layout.slot(1)? else {
                continue;
            };
            for seg_id in stats_layout.segment_ids() {
                let raw_id = *seg_id;
                if wanted.iter().any(|&(existing, _)| existing == raw_id) {
                    continue;
                }
                if let Some(spec) = usize::try_from(raw_id)
                    .ok()
                    .and_then(|i| footer.segment_map().get(i))
                {
                    wanted.push((
                        raw_id,
                        ReadTarget {
                            object,
                            read: ByteRead::Range {
                                offset: spec.offset,
                                len: spec.length,
                                alignment: spec.alignment,
                            },
                        },
                    ));
                }
            }
        }
        if wanted.is_empty() {
            return Ok(FxHashMap::default());
        }
        let handles = fetch_batch(io, wanted.iter().map(|&(_, target)| target), true).await?;
        Ok(wanted.into_iter().map(|(id, _)| id).zip(handles).collect())
    }
}

/// Fetches one zone-map segment without retaining it in `io`'s scope.
async fn fetch_one(io: &mut IoCx<'_>, target: ReadTarget) -> VortexResult<BufferHandle> {
    fetch_batch(io, [target], false)
        .await?
        .pop()
        .ok_or_else(|| vortex_err!("empty ReadBatch result"))
}

/// Fetches `targets` as one `Pioneer` batch, flushing under `io`'s scope when `in_scope`.
async fn fetch_batch(
    io: &mut IoCx<'_>,
    targets: impl IntoIterator<Item = ReadTarget>,
    in_scope: bool,
) -> VortexResult<Vec<BufferHandle>> {
    let targets: Vec<ReadTarget> = targets.into_iter().collect();
    let mut builder = ReadBatchBuilder::with_capacity(targets.len());
    for target in targets {
        let _ = builder.add_fetch(target);
    }
    let batch = io.session_mut().submit_batch(builder, Priority::Pioneer);
    if in_scope {
        io.flush();
    } else {
        let scheduler = Arc::clone(io.scheduler());
        scheduler.flush(io.session_mut(), None);
    }
    poll_fn(|cx| match batch.poll() {
        ReadBatchStep::Ready(res) => Poll::Ready(res.map_err(|e| vortex_err!("{e}"))),
        ReadBatchStep::Blocked(waiter) => {
            if waiter.register(cx.waker().clone()) {
                cx.waker().wake_by_ref();
            }
            Poll::Pending
        }
    })
    .await
}
