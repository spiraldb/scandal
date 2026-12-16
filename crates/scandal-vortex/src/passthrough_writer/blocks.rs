//! Encode one merged batch with the destination's array context and segment IDs.
//! Vortex handles struct validity and compression. The compaction writer owns
//! zone summaries across batches and the one footer for the entire output.

use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::Mutex;
use vortex_array::ArrayRef;
use vortex_btrblocks::BtrBlocksCompressor;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};
use vortex_layout::layouts::chunked::writer::ChunkedLayoutStrategy;
use vortex_layout::layouts::collect::CollectStrategy;
use vortex_layout::layouts::compressed::{CompressingStrategy, CompressorPlugin};
use vortex_layout::layouts::constant::ConstantStrategy;
use vortex_layout::layouts::flat::writer::FlatLayoutStrategy;
use vortex_layout::layouts::repartition::{RepartitionStrategy, RepartitionWriterOptions};
use vortex_layout::layouts::table::TableStrategy;
use vortex_layout::segments::{SegmentId, SegmentSink};
use vortex_layout::sequence::{SequenceId, SequentialArrayStreamExt};
use vortex_layout::{LayoutRef, LayoutStrategy, LayoutWriterContext};
use vortex_session::VortexSession;

use super::VortexPassthroughWriter;

pub(super) fn block_strategy(session: &VortexSession, rows: usize) -> TableStrategy {
    let compressor: Arc<dyn CompressorPlugin> =
        Arc::new(BtrBlocksCompressor::from_session(session));
    let flat = FlatLayoutStrategy::default();
    let validity = CollectStrategy::new(CompressingStrategy::new(flat.clone(), compressor.clone()));
    let blocks = RepartitionStrategy::new(
        CompressingStrategy::new(ChunkedLayoutStrategy::new(flat.clone()), compressor),
        RepartitionWriterOptions {
            block_size_minimum: 0,
            block_len_multiple: rows,
            block_size_target: None,
            canonicalize: false,
        },
    );
    TableStrategy::new(
        Arc::new(validity),
        Arc::new(ConstantStrategy::new(blocks, flat)),
    )
}

// Layout strategies may finish blocks concurrently. Keep the encoded buffers
// until the whole batch succeeds. No lock or mutable collector crosses a task.
struct BatchSegments {
    base: usize,
    blocks: Mutex<Vec<Vec<ByteBuffer>>>,
}

#[async_trait]
impl SegmentSink for BatchSegments {
    async fn write(
        &self,
        mut sequence: SequenceId,
        buffers: Vec<ByteBuffer>,
    ) -> VortexResult<SegmentId> {
        sequence.collapse().await;
        let mut blocks = self.blocks.lock();
        let id = u32::try_from(self.base.saturating_add(blocks.len()))
            .map_err(|_| vortex_err!("segment ID overflow"))?;
        blocks.push(buffers);
        Ok(SegmentId::from(id))
    }
}

impl VortexPassthroughWriter {
    pub(super) async fn encode_blocks(&mut self, batch: ArrayRef) -> VortexResult<LayoutRef> {
        let sink = Arc::new(BatchSegments {
            base: self.segments.specs.len(),
            blocks: Mutex::default(),
        });
        let (start, eof) = SequenceId::root().split();
        let layout = self
            .blocks
            .write_stream(
                LayoutWriterContext::new(self.array_ctx.clone()),
                sink.clone(),
                batch.to_array_stream().sequenced(start),
                eof,
                &self.session,
            )
            .await?;
        let blocks = std::mem::take(&mut *sink.blocks.lock());
        for (index, buffers) in blocks.into_iter().enumerate() {
            let id = self.segments.append_array(&buffers)?;
            debug_assert_eq!(*id as usize, sink.base + index);
        }
        Ok(layout)
    }
}
