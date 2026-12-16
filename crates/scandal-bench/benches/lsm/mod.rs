//! Input runs shared by the Vortex compaction benchmarks.

use std::path::Path;

use vortex_array::stream::ArrayStreamAdapter;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_file::{WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex_session::VortexSession;

use super::{BenchResult, ZONE_ROWS};

pub(super) async fn write_run(
    session: &VortexSession,
    path: &Path,
    chunks: Vec<ArrayRef>,
) -> BenchResult {
    let dtype = chunks[0].dtype().clone();
    // One data segment per block per column, plus one zone map per column.
    let expected = dtype
        .as_struct_fields_opt()
        .ok_or("expected a struct fixture")?
        .nfields()
        * (chunks.len() + 1);
    let stream = ArrayStreamAdapter::new(dtype, futures::stream::iter(chunks.into_iter().map(Ok)));
    let strategy = WriteStrategyBuilder::from_session(session)
        .with_row_block_size(ZONE_ROWS)
        .with_data_block_target_bytes(None)
        // Decline cross-block dictionaries while keeping block compression.
        // A zero byte limit starts a new dictionary at each distinct key.
        .with_probe_compressor(|sample: &ArrayRef, _: &mut ExecutionCtx| Ok(sample.clone()))
        .build();
    let tmp = path.with_extension("vortex.tmp");
    let mut file = tokio::fs::File::create(&tmp).await?;
    let summary = session
        .write_options()
        .disable_editions()
        .with_strategy(strategy)
        .write(&mut file, stream)
        .await?;
    tokio::io::AsyncWriteExt::flush(&mut file).await?;
    let actual = summary.footer().segment_map().len();
    if actual != expected {
        return Err(format!("expected {expected} zone-isolated segments, got {actual}").into());
    }
    std::fs::rename(tmp, path)?;
    Ok(())
}
