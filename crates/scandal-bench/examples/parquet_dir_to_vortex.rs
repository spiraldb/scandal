//! Streaming parallel Parquet-directory to Vortex-directory converter.
//!
//! Usage:
//!   cargo run -p scandal-bench --profile samply --example parquet_dir_to_vortex -- \
//!     <parquet_dir> <vortex_dir> [concurrency]

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use futures::StreamExt;
use parquet::arrow::ParquetRecordBatchStreamBuilder;
use tokio::io::AsyncWriteExt;
use tokio::sync::Semaphore;
use vortex::VortexSessionDefault;
use vortex_array::stream::ArrayStreamAdapter;
use vortex_arrow::ArrowSessionExt;
use vortex_error::vortex_err;
use vortex_file::VortexWriteOptions;
use vortex_session::VortexSession;

type BenchResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

async fn convert_one(pq_path: PathBuf, vx_path: PathBuf, session: VortexSession) -> BenchResult {
    if vx_path.exists() {
        return Ok(());
    }
    let file = tokio::fs::File::open(&pq_path).await?;
    let builder = ParquetRecordBatchStreamBuilder::new(file)
        .await?
        .with_batch_size(65_536);
    let schema = Arc::clone(builder.schema());
    let dtype = session.arrow().from_arrow_schema(schema.as_ref())?;
    let pq_stream = builder.build()?;
    let session_for_map = session.clone();
    let array_stream = ArrayStreamAdapter::new(
        dtype,
        pq_stream.map(move |batch_res| {
            let batch = batch_res.map_err(|e| vortex_err!("parquet read: {e}"))?;
            let batch_schema = batch.schema();
            session_for_map
                .arrow()
                .from_arrow_record_batch(batch, batch_schema.as_ref())
        }),
    );

    let tmp_path = vx_path.with_extension("vortex.tmp");
    let mut out = tokio::fs::File::create(&tmp_path).await?;
    VortexWriteOptions::new(session)
        .write(&mut out, array_stream)
        .await?;
    out.flush().await?;
    drop(out);
    tokio::fs::rename(&tmp_path, &vx_path).await?;
    Ok(())
}

fn collect_parquet_files(dir: &Path) -> BenchResult<Vec<PathBuf>> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        if path.extension().and_then(|e| e.to_str()) == Some("parquet") {
            out.push(path);
        }
    }
    out.sort();
    Ok(out)
}

#[tokio::main]
async fn main() -> BenchResult {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 3 {
        return Err("usage: parquet_dir_to_vortex <parquet_dir> <vortex_dir> [concurrency]".into());
    }
    let pq_dir = PathBuf::from(&args[1]);
    let vx_dir = PathBuf::from(&args[2]);
    let concurrency: usize = args.get(3).and_then(|s| s.parse().ok()).unwrap_or(8).max(1);

    std::fs::create_dir_all(&vx_dir)?;
    let files = collect_parquet_files(&pq_dir)?;
    let total = files.len();
    let t0 = Instant::now();
    println!(
        "Converting {total} Parquet files from {} -> {} (concurrency={concurrency})",
        pq_dir.display(),
        vx_dir.display()
    );

    let sem = Arc::new(Semaphore::new(concurrency));
    let done = Arc::new(AtomicUsize::new(0));
    let session = VortexSession::default();
    let mut handles = Vec::with_capacity(total);

    for pq_path in files {
        let stem = pq_path
            .file_stem()
            .and_then(|s| s.to_str())
            .ok_or("invalid parquet filename")?
            .to_owned();
        let vx_path = vx_dir.join(format!("{stem}.vortex"));
        let sem = Arc::clone(&sem);
        let done = Arc::clone(&done);
        let session = session.clone();
        handles.push(tokio::spawn(async move {
            let _permit = sem.acquire_owned().await?;
            convert_one(pq_path, vx_path, session).await?;
            let n = done.fetch_add(1, Ordering::Relaxed) + 1;
            if n == total || n.is_multiple_of(10) {
                println!(
                    "  converted {n}/{total} ({:.1}s)",
                    t0.elapsed().as_secs_f64()
                );
            }
            Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
        }));
    }

    for h in handles {
        h.await??;
    }
    println!(
        "Finished converting {total} files in {:.1}s",
        t0.elapsed().as_secs_f64()
    );
    Ok(())
}
