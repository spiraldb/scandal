//! Direct file-level control using Lance's scheduler, decoder and Arrow output.

use std::sync::Arc;
use std::time::Instant;

use arrow58::array::UInt32Array;
use futures::{StreamExt, TryStreamExt};
use lance::Dataset;
use lance_core::cache::LanceCache;
use lance_encoding::decoder::FilterExpression;
use lance_file::reader::{FileReader, FileReaderOptions};
use lance_file::versions::reader_projection_from_column_names;
use lance_io::ReadBatchParams;
use lance_io::object_store::ObjectStore;
use lance_io::scheduler::{ScanScheduler, SchedulerConfig};
use lance_io::utils::CachedFileSize;

use crate::Result;
use crate::engines::Sample;
use crate::workload::Query;

pub struct NativeFile {
    reader: FileReader,
    store: Arc<ObjectStore>,
}

impl NativeFile {
    pub async fn open(dataset: &Dataset, key: &str) -> Result<Self> {
        let store = dataset.object_store(None).await?;
        let path = dataset
            .data_dir()
            .join(key.strip_prefix("data/").ok_or("expected a data file")?);
        // Match Lance's take benchmark I/O budget and reuse the opened
        // reader with the 128 MiB metadata cache used in its reader benchmark.
        let scheduler = ScanScheduler::new(
            Arc::clone(&store),
            SchedulerConfig::new(2 * 1024 * 1024 * 1024),
        );
        let file = scheduler
            .open_file(&path, &CachedFileSize::unknown())
            .await?;
        let reader = FileReader::try_open(
            file,
            None,
            Arc::default(),
            &LanceCache::with_capacity(128 * 1024 * 1024),
            FileReaderOptions::default(),
        )
        .await?;
        Ok(Self { reader, store })
    }

    pub async fn run(&self, q: &Query, check: Option<i64>) -> Result<Sample> {
        if q.predicate().is_some() || q.limit.is_some() {
            return Err("direct Lance reader requires an unfiltered scan or take".into());
        }
        self.store.io_stats_incremental();
        let start = Instant::now();
        let projection = reader_projection_from_column_names(
            self.reader.version(),
            self.reader.schema(),
            &q.names(),
        )?;
        let (params, batch_size) = match &q.offsets {
            Some(offsets) => {
                let indices = offsets
                    .iter()
                    .copied()
                    .map(u32::try_from)
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                (ReadBatchParams::Indices(UInt32Array::from(indices)), 1024)
            }
            None => (ReadBatchParams::RangeFull, 16 * 1024),
        };
        let tasks = self
            .reader
            .read_tasks(
                params,
                batch_size,
                Some(projection),
                FilterExpression::no_filter(),
            )
            .await?
            .map(|task| task.task);
        let batches = if q.offsets.is_some() {
            tasks.buffered(16).try_collect::<Vec<_>>().await?
        } else {
            tasks.buffer_unordered(16).try_collect::<Vec<_>>().await?
        };
        let seconds = start.elapsed().as_secs_f64();
        let io = self.store.io_stats_incremental();
        if let Some(rows) = check {
            q.verify_native(&batches, rows)?;
        }
        Ok(Sample {
            seconds,
            rows: batches.iter().map(|b| b.num_rows()).sum(),
            bytes: io.read_bytes,
            reads: io.read_iops,
        })
    }
}
