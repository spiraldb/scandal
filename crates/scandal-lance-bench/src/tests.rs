use crate::{Result, run};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn verify_file_and_fragmented_table_against_both_lance_paths() -> Result<()> {
    run(10_001, 0, 10_001).await?;
    run(10_001, 0, 4096).await
}
