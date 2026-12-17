//! Process-wide Linux storage counters around SQL execution. The page cache
//! belongs to the file, so eviction experiments should use isolated inputs.

use std::path::PathBuf;

#[cfg(target_os = "linux")]
use rustix::fs::{Advice, fadvise};

use super::{BenchResult, CliArgs, EngineVariant, TableFiles, collect_data_files};

pub(super) struct DiskTracker {
    enabled: bool,
    files: Vec<PathBuf>,
}

impl DiskTracker {
    pub(super) fn new(
        args: &CliArgs,
        engine: EngineVariant,
        tables: &[TableFiles],
    ) -> BenchResult<Self> {
        let mut files = Vec::new();
        if args.evict_files {
            for table in tables {
                let (path, ext) = match engine {
                    EngineVariant::DfParquet
                    | EngineVariant::ScandalParquet
                    | EngineVariant::ScandalParquetOpt => (&table.parquet_path, "parquet"),
                    EngineVariant::VortexDf
                    | EngineVariant::ScandalVortex
                    | EngineVariant::ScandalVortexOpt => (&table.vortex_path, "vortex"),
                };
                files.extend(
                    collect_data_files(path, ext)?
                        .into_iter()
                        .map(|(path, _)| path),
                );
            }
        }
        // New fixture data may still be dirty. Sync it once before the
        // first sample, as DONTNEED need not evict dirty pages.
        for path in &files {
            std::fs::File::open(path)?.sync_data()?;
        }
        Ok(Self {
            enabled: args.track_disk,
            files,
        })
    }

    pub(super) fn before_query(&self) -> BenchResult<Option<u64>> {
        #[cfg(target_os = "linux")]
        for path in &self.files {
            let file = std::fs::File::open(path)?;
            // A zero length advises through EOF. Success cannot guarantee
            // eviction of dirty, mapped or concurrently accessed pages.
            fadvise(&file, 0, None, Advice::DontNeed)
                .map_err(|err| format!("fadvise(DONTNEED) failed for {}: {err}", path.display()))?;
        }
        self.enabled.then(read_bytes).transpose()
    }

    pub(super) fn after_query(&self, before: Option<u64>) -> BenchResult<String> {
        let Some(before) = before else {
            return Ok(String::new());
        };
        let delta = read_bytes()?
            .checked_sub(before)
            .ok_or("process read_bytes decreased")?;
        Ok(format!(
            " disk_read_bytes={delta} evict_files={}",
            !self.files.is_empty()
        ))
    }
}

fn read_bytes() -> BenchResult<u64> {
    let io = std::fs::read_to_string("/proc/self/io")?;
    let count = io
        .lines()
        .find_map(|line| line.strip_prefix("read_bytes:"))
        .ok_or("missing read_bytes in /proc/self/io")?;
    Ok(count.trim().parse()?)
}
