//! Coarse Tier-1 deterministic dataset generator (Parquet Zstd-3 + Vortex).

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{Float64Array, Int32Array, Int64Array, ListArray, RecordBatch, StringArray};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use vortex_arrow::ArrowSessionExt;
use vortex_file::VortexWriteOptions;
use vortex_session::VortexSession;

/// Tier-1 benchmark dataset kinds.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum DatasetKind {
    LineitemSf01,
    Clickbench1M,
    Statpopgen5K,
    Wide1K,
}

/// Paths to cached Parquet and Vortex files for a generated dataset.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DatasetPaths {
    pub parquet: PathBuf,
    pub vortex: PathBuf,
}

/// Deterministic, cached dataset generator.
#[derive(Debug, Default)]
pub struct DatasetGen;

impl DatasetGen {
    /// Ensures `kind` is generated and cached under `cache_dir`, returning its Parquet & Vortex paths.
    pub fn ensure(
        cache_dir: &Path,
        kind: DatasetKind,
        session: &VortexSession,
    ) -> Result<DatasetPaths, Box<dyn std::error::Error + Send + Sync>> {
        std::fs::create_dir_all(cache_dir)?;
        let stem = match kind {
            DatasetKind::LineitemSf01 => "lineitem_sf01",
            DatasetKind::Clickbench1M => "clickbench_1m",
            DatasetKind::Statpopgen5K => "statpopgen_5k",
            DatasetKind::Wide1K => "wide_1k",
        };
        let parquet = cache_dir.join(format!("{stem}.parquet"));
        let vortex = cache_dir.join(format!("{stem}.vortex"));
        if parquet.exists() && vortex.exists() {
            return Ok(DatasetPaths { parquet, vortex });
        }

        let batch = Self::build_batch(kind)?;
        if !parquet.exists() {
            Self::write_parquet(&parquet, &batch)?;
        }
        if !vortex.exists() {
            Self::write_vortex(&vortex, &batch, session)?;
        }
        Ok(DatasetPaths { parquet, vortex })
    }

    fn write_parquet(
        path: &Path,
        batch: &RecordBatch,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let props = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
            .set_dictionary_page_size_limit(64 * 1024)
            .set_statistics_enabled(EnabledStatistics::Page)
            .build();
        let file = File::create(path)?;
        let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(props))?;
        writer.write(batch)?;
        writer.close()?;
        Ok(())
    }

    fn write_vortex(
        path: &Path,
        batch: &RecordBatch,
        session: &VortexSession,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let array = session
            .arrow()
            .from_arrow_record_batch(batch.clone(), batch.schema().as_ref())?;
        let mut buf = Vec::new();
        let session_cloned = session.clone();
        if tokio::runtime::Handle::try_current().is_ok() {
            buf = std::thread::spawn(move || -> Result<Vec<u8>, Box<dyn std::error::Error + Send + Sync>> {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?;
                let mut inner = Vec::new();
                rt.block_on(async {
                    VortexWriteOptions::new(session_cloned)
                        .write(&mut inner, array.to_array_stream())
                        .await
                })?;
                Ok(inner)
            })
            .join()
            .map_err(|_| "vortex writer thread panicked")??;
        } else {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            rt.block_on(async {
                VortexWriteOptions::new(session_cloned)
                    .write(&mut buf, array.to_array_stream())
                    .await
            })?;
        }
        std::fs::write(path, &buf)?;
        Ok(())
    }

    fn build_batch(
        kind: DatasetKind,
    ) -> Result<RecordBatch, Box<dyn std::error::Error + Send + Sync>> {
        match kind {
            DatasetKind::LineitemSf01 => Self::build_lineitem(600_000),
            DatasetKind::Clickbench1M => Self::build_clickbench(1_000_000),
            DatasetKind::Statpopgen5K => Self::build_statpopgen(5_000, 4_000),
            DatasetKind::Wide1K => Self::build_wide(1_000, 10_000),
        }
    }

    fn build_lineitem(
        rows: usize,
    ) -> Result<RecordBatch, Box<dyn std::error::Error + Send + Sync>> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("l_shipdate", DataType::Int32, false),
            Field::new("l_discount", DataType::Float64, false),
            Field::new("l_quantity", DataType::Float64, false),
            Field::new("l_extendedprice", DataType::Float64, false),
            Field::new("l_returnflag", DataType::Utf8, false),
            Field::new("l_linestatus", DataType::Utf8, false),
            Field::new("l_comment", DataType::Utf8, false),
        ]));
        let rows_i32 = i32::try_from(rows)?;
        let shipdate = Int32Array::from_iter_values(
            (0..rows_i32).map(|i| 8000 + ((i * 2500) / rows_i32) + (i % 7)),
        );
        let discount = Float64Array::from_iter_values((0..rows).map(|i| f64::from(u32::try_from(i % 11).unwrap_or(0)) * 0.01));
        let quantity = Float64Array::from_iter_values((0..rows).map(|i| 1.0 + f64::from(u32::try_from(i % 50).unwrap_or(0))));
        let ext_price =
            Float64Array::from_iter_values((0..rows).map(|i| 100.0 + f64::from(u32::try_from(i % 1000).unwrap_or(0)) * 1.5));
        let returnflag = StringArray::from_iter_values((0..rows).map(|i| match i % 3 {
            0 => "A",
            1 => "N",
            _ => "R",
        }));
        let linestatus = StringArray::from_iter_values((0..rows).map(|i| {
            if i % 2 == 0 { "F" } else { "O" }
        }));
        let comment = StringArray::from_iter_values((0..rows).map(|i| {
            if i % 5 == 0 {
                "regular express packages"
            } else {
                "standard delivery"
            }
        }));
        Ok(RecordBatch::try_new(
            schema,
            vec![
                Arc::new(shipdate),
                Arc::new(discount),
                Arc::new(quantity),
                Arc::new(ext_price),
                Arc::new(returnflag),
                Arc::new(linestatus),
                Arc::new(comment),
            ],
        )?)
    }

    fn build_clickbench(
        rows: usize,
    ) -> Result<RecordBatch, Box<dyn std::error::Error + Send + Sync>> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("EventTime", DataType::Int64, false),
            Field::new("WatchID", DataType::Int64, false),
            Field::new("UserID", DataType::Int64, false),
            Field::new("URL", DataType::Utf8, false),
            Field::new("SearchPhrase", DataType::Utf8, false),
        ]));
        let rows_i64 = i64::try_from(rows)?;
        let event_time = Int64Array::from_iter_values((0..rows_i64).map(|i| 1_372_636_800 + i));
        let watch_id = Int64Array::from_iter_values(
            (0..rows_i64).map(|i| i.wrapping_mul(6364136223846793005)),
        );
        let user_id = Int64Array::from_iter_values((0..rows_i64).map(|i| i % 100_000));
        let url_pool: Vec<String> = (0..10_000)
            .map(|k| match k % 4 {
                0 => format!("https://example.com/news/tech/{k}"),
                1 => format!("https://example.com/shop/cart/{k}"),
                2 => format!("https://example.com/search?q=vortex&p={k}"),
                _ => format!("https://example.com/home/{k}"),
            })
            .collect();
        let url = StringArray::from_iter_values((0..rows).map(|i| url_pool[i % url_pool.len()].as_str()));
        let phrase = StringArray::from_iter_values((0..rows).map(|i| match i % 5 {
            0 => "google",
            1 => "vortex columnar",
            2 => "rust parquet",
            _ => "",
        }));
        Ok(RecordBatch::try_new(
            schema,
            vec![
                Arc::new(event_time),
                Arc::new(watch_id),
                Arc::new(user_id),
                Arc::new(url),
                Arc::new(phrase),
            ],
        )?)
    }

    fn build_statpopgen(
        parents: usize,
        elems_per_row: usize,
    ) -> Result<RecordBatch, Box<dyn std::error::Error + Send + Sync>> {
        let item_field = Arc::new(Field::new("item", DataType::Int32, false));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "genotypes",
            DataType::List(Arc::clone(&item_field)),
            false,
        )]));
        let total_elems = parents * elems_per_row;
        let values = Arc::new(Int32Array::from_iter_values((0..total_elems).map(|i| {
            i32::try_from((i.wrapping_mul(2654435761) >> 24) % 3).unwrap_or(0)
        })));
        let offsets = OffsetBuffer::from_lengths(std::iter::repeat_n(elems_per_row, parents));
        let list = ListArray::new(item_field, offsets, values, None);
        Ok(RecordBatch::try_new(schema, vec![Arc::new(list)])?)
    }

    fn build_wide(
        cols: usize,
        rows: usize,
    ) -> Result<RecordBatch, Box<dyn std::error::Error + Send + Sync>> {
        let fields: Vec<Field> = (0..cols)
            .map(|c| Field::new(format!("c_{c}"), DataType::Int32, false))
            .collect();
        let schema = Arc::new(Schema::new(fields));
        let rows_i32 = i32::try_from(rows)?;
        let col_arr: Arc<dyn arrow_array::Array> =
            Arc::new(Int32Array::from_iter_values(0..rows_i32));
        let arrays = vec![col_arr; cols];
        Ok(RecordBatch::try_new(schema, arrays)?)
    }
}
