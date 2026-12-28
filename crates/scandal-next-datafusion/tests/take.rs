use std::fs::File;
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use datafusion::common::Result;
use datafusion::execution::TaskContext;
use futures::TryStreamExt;
use parquet::arrow::ArrowWriter;
use scandal_next::plan::Directory;
use scandal_next_datafusion::NextTable;

#[tokio::test]
async fn independent_epochs() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let paths = [0, 1].map(|i| dir.path().join(format!("{i}.parquet")));
    for (i, path) in paths.iter().enumerate() {
        let values = Int64Array::from_iter_values((0..100).map(|x| i as i64 * 100 + x));
        let rows = RecordBatch::try_from_iter([("x", Arc::new(values) as arrow_array::ArrayRef)])?;
        let mut writer = ArrowWriter::try_new(File::create(path)?, rows.schema(), None)?;
        writer.write(&rows)?;
        writer.close()?;
    }
    let table = NextTable::open(paths).await?;
    let task = TaskContext::default();
    let (table, task) = (&table, &task);
    let epoch = |i: u64| async move {
        let mut take = table.take(vec![0], &task).await?;
        take.announce(1, Arc::from([i, i]))?;
        take.announce(
            2,
            Arc::from([
                Directory::STRIDE + 7,
                u64::MAX,
                i,
                Directory::STRIDE + 100,
                i,
            ]),
        )?;
        take.cancel(1);
        take.announce(3, Arc::from([9]))?;
        take.end();
        let (id, rows, missing) = take.arrow().try_next().await?.unwrap();
        assert_eq!(id, 2);
        assert_eq!(missing, [1, 3]);
        assert_eq!(
            rows.column(0).as_ref(),
            &Int64Array::from(vec![107, i as i64, i as i64])
        );
        if i != 0 {
            assert_eq!(take.try_next().await?.unwrap().id, 3);
            assert!(take.try_next().await?.is_none());
        }
        Ok::<_, datafusion::common::DataFusionError>(())
    };
    futures::try_join!(epoch(0), epoch(4))?;
    Ok(())
}
