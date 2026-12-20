//! Deterministic rows in two permutations and a skewed, evolving directory.
use std::fs::{self, File};
use std::path::Path;
use std::sync::Arc;

use arrow_array::{Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use futures::stream;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use tokio::io::AsyncWriteExt;
use vortex::VortexSessionDefault;
use vortex_array::stream::ArrayStreamAdapter;
use vortex_arrow::ArrowSessionExt;
use vortex_file::VortexWriteOptions;
use vortex_session::VortexSession;

use super::Result;

pub const ROWS: usize = 524_288;
pub const MATCHES: usize = ROWS / 64;
pub const SHARDS: usize = 33;

fn batch(start: usize, len: usize, scattered: bool, evolved: bool) -> Result<RecordBatch> {
    let mut fields = vec![];
    let mut columns: Vec<Arc<dyn Array>> = vec![];
    for column in 0..if evolved { 9 } else { 8 } {
        let name = match column {
            0 => "id".to_string(),
            1 => "payload".to_string(),
            _ => format!("extra{column}"),
        };
        fields.push(Field::new(name, DataType::Int64, column == 8));
        columns.push(Arc::new(Int64Array::from_iter_values(
            (start..start + len).map(|pos| {
                let id = if scattered {
                    pos % 64 * MATCHES + pos / 64
                } else {
                    pos
                };
                value(column, id)
            }),
        )));
    }
    Ok(RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        columns,
    )?)
}

pub fn value(column: usize, id: usize) -> i64 {
    match column {
        0 => id as i64,
        1 => (id % 10007) as i64,
        _ => ((id * (column * 1031 + 1)) % 1_000_003) as i64,
    }
}

fn parquet(path: &Path, data: &RecordBatch) -> Result<()> {
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(32768))
        .build();
    let mut writer = ArrowWriter::try_new(File::create_new(path)?, data.schema(), Some(props))?;
    writer.write(data)?;
    writer.close()?;
    Ok(())
}

pub async fn write(dir: &Path) -> Result<()> {
    fs::create_dir_all(dir)?;
    for layout in ["clustered", "scattered"] {
        let data = batch(0, ROWS, layout == "scattered", false)?;
        parquet(&dir.join(format!("{layout}.parquet")), &data)?;
        let session = VortexSession::default();
        let dtype = session.arrow().from_arrow_schema(data.schema().as_ref())?;
        let schema = data.schema();
        let array = session
            .arrow()
            .from_arrow_record_batch(data, schema.as_ref())?;
        let arrays = ArrayStreamAdapter::new(dtype, stream::iter([Ok(array)]));
        let mut out = tokio::fs::File::create_new(dir.join(format!("{layout}.vortex"))).await?;
        VortexWriteOptions::new(session)
            .write(&mut out, arrays)
            .await?;
        out.flush().await?;
    }
    let mut start = 0;
    for i in 0..SHARDS {
        let len = if i == 0 {
            ROWS * 3 / 4
        } else {
            ROWS / 4 / (SHARDS - 1)
        };
        parquet(
            &dir.join(format!("part{i}.parquet")),
            &batch(start, len, true, i > 0)?,
        )?;
        start += len;
    }
    assert_eq!(start, ROWS);
    Ok(())
}
