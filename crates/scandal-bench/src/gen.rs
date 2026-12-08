//! Tier-1 & Tier-2 deterministic dataset generator (Parquet Zstd-3 + Vortex).

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{
    ArrayRef as ArrowArrayRef, Float64Array, Int32Array, Int64Array, ListArray, RecordBatch,
    StringArray, StructArray,
};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType, Field, Fields, Schema};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::stream::ArrayStreamAdapter;
use vortex_arrow::ArrowSessionExt;
use vortex_file::VortexWriteOptions;
use vortex_session::VortexSession;

/// Tier-1 & Tier-2 benchmark dataset kinds.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum DatasetKind {
    // Tier 1 (Coarse):
    LineitemSf01,
    Clickbench1M,
    Statpopgen5K,
    Wide1K,
    // Tier 2 (Full Scale):
    Wide10K,
    LineitemSf1,
    PolarsignalsNested,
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
        let stem = Self::stem(kind);
        let parquet = cache_dir.join(format!("{stem}.parquet"));
        let vortex = cache_dir.join(format!("{stem}.vortex"));
        if parquet.exists() && vortex.exists() {
            return Ok(DatasetPaths { parquet, vortex });
        }

        if kind == DatasetKind::LineitemSf1 {
            Self::ensure_lineitem_sf1(&parquet, &vortex, session)?;
            return Ok(DatasetPaths { parquet, vortex });
        }

        let batch = Self::build_batch(kind)?;
        if !parquet.exists() {
            let max_rg = match kind {
                DatasetKind::PolarsignalsNested => Some(5_000),
                _ => None,
            };
            Self::write_parquet_with_rg(&parquet, &batch, max_rg)?;
        }
        if !vortex.exists() {
            Self::write_vortex(&vortex, &batch, session)?;
        }
        Ok(DatasetPaths { parquet, vortex })
    }

    /// Ensures only the Parquet file for `kind` is generated and cached under `cache_dir`.
    pub fn ensure_parquet(
        cache_dir: &Path,
        kind: DatasetKind,
    ) -> Result<PathBuf, Box<dyn std::error::Error + Send + Sync>> {
        std::fs::create_dir_all(cache_dir)?;
        let parquet = cache_dir.join(format!("{}.parquet", Self::stem(kind)));
        if parquet.exists() {
            return Ok(parquet);
        }
        if kind == DatasetKind::LineitemSf1 {
            Self::write_lineitem_sf1_parquet(&parquet)?;
            return Ok(parquet);
        }
        let batch = Self::build_batch(kind)?;
        let max_rg = match kind {
            DatasetKind::PolarsignalsNested => Some(5_000),
            _ => None,
        };
        Self::write_parquet_with_rg(&parquet, &batch, max_rg)?;
        Ok(parquet)
    }

    /// Returns the Vortex `DType::Struct` for `LineitemSf01` / `LineitemSf1`.
    #[must_use]
    pub fn lineitem_dtype() -> DType {
        DType::struct_(
            [
                (
                    "l_shipdate",
                    DType::Primitive(PType::I32, Nullability::NonNullable),
                ),
                (
                    "l_discount",
                    DType::Primitive(PType::F64, Nullability::NonNullable),
                ),
                (
                    "l_quantity",
                    DType::Primitive(PType::F64, Nullability::NonNullable),
                ),
                (
                    "l_extendedprice",
                    DType::Primitive(PType::F64, Nullability::NonNullable),
                ),
                ("l_returnflag", DType::Utf8(Nullability::NonNullable)),
                ("l_linestatus", DType::Utf8(Nullability::NonNullable)),
                ("l_comment", DType::Utf8(Nullability::NonNullable)),
            ],
            Nullability::NonNullable,
        )
    }

    /// Returns the Vortex `DType::Struct` for `Clickbench1M` / `clickbench_10m`.
    #[must_use]
    pub fn clickbench_dtype() -> DType {
        DType::struct_(
            [
                (
                    "EventTime",
                    DType::Primitive(PType::I64, Nullability::NonNullable),
                ),
                (
                    "WatchID",
                    DType::Primitive(PType::I64, Nullability::NonNullable),
                ),
                (
                    "UserID",
                    DType::Primitive(PType::I64, Nullability::NonNullable),
                ),
                ("URL", DType::Utf8(Nullability::NonNullable)),
                ("SearchPhrase", DType::Utf8(Nullability::NonNullable)),
            ],
            Nullability::NonNullable,
        )
    }

    const fn stem(kind: DatasetKind) -> &'static str {
        match kind {
            DatasetKind::LineitemSf01 => "lineitem_sf01",
            DatasetKind::Clickbench1M => "clickbench_1m",
            DatasetKind::Statpopgen5K => "statpopgen_5k",
            DatasetKind::Wide1K => "wide_1k",
            DatasetKind::Wide10K => "wide_10k",
            DatasetKind::LineitemSf1 => "lineitem_sf1",
            DatasetKind::PolarsignalsNested => "polarsignals_nested",
        }
    }

    fn write_parquet_with_rg(
        path: &Path,
        batch: &RecordBatch,
        max_rg_rows: Option<usize>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let mut builder = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
            .set_dictionary_page_size_limit(64 * 1024)
            .set_statistics_enabled(EnabledStatistics::Page);
        if let Some(rg) = max_rg_rows {
            builder = builder.set_max_row_group_row_count(Some(rg));
        }
        let props = builder.build();
        let tmp_path = path.with_extension("parquet.tmp");
        let file = File::create(&tmp_path)?;
        let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(props))?;
        writer.write(batch)?;
        writer.close()?;
        std::fs::rename(&tmp_path, path)?;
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
        let session_cloned = session.clone();
        let buf = Self::run_blocking_tokio(move || async move {
            let mut inner = Vec::new();
            VortexWriteOptions::new(session_cloned)
                .write(&mut inner, array.to_array_stream())
                .await?;
            Ok(inner)
        })?;
        let tmp_path = path.with_extension("vortex.tmp");
        std::fs::write(&tmp_path, &buf)?;
        std::fs::rename(&tmp_path, path)?;
        Ok(())
    }

    fn run_blocking_tokio<F, Fut, T>(f: F) -> Result<T, Box<dyn std::error::Error + Send + Sync>>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<T, Box<dyn std::error::Error + Send + Sync>>>
            + Send,
        T: Send + 'static,
    {
        if tokio::runtime::Handle::try_current().is_ok() {
            std::thread::spawn(
                move || -> Result<T, Box<dyn std::error::Error + Send + Sync>> {
                    let rt = tokio::runtime::Builder::new_multi_thread()
                        .enable_all()
                        .build()?;
                    rt.block_on(f())
                },
            )
            .join()
            .map_err(|_| "vortex writer thread panicked")?
        } else {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()?;
            rt.block_on(f())
        }
    }

    fn ensure_lineitem_sf1(
        parquet_path: &Path,
        vortex_path: &Path,
        session: &VortexSession,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if !parquet_path.exists() {
            Self::write_lineitem_sf1_parquet(parquet_path)?;
        }
        if !vortex_path.exists() {
            Self::write_lineitem_sf1_vortex(vortex_path, session)?;
        }
        Ok(())
    }

    fn build_lineitem_sf1_chunks()
    -> Result<(Arc<Schema>, Vec<RecordBatch>), Box<dyn std::error::Error + Send + Sync>> {
        const CHUNK_ROWS: usize = 600_000;
        const NUM_CHUNKS: usize = 10;
        const TOTAL_ROWS: i64 = (CHUNK_ROWS * NUM_CHUNKS) as i64;

        let schema = Self::lineitem_schema();
        let discount: ArrowArrayRef = Arc::new(Float64Array::from_iter_values(
            (0..CHUNK_ROWS).map(|i| f64::from(u32::try_from(i % 11).unwrap_or(0)) * 0.01),
        ));
        let quantity: ArrowArrayRef = Arc::new(Float64Array::from_iter_values(
            (0..CHUNK_ROWS).map(|i| 1.0 + f64::from(u32::try_from(i % 50).unwrap_or(0))),
        ));
        let ext_price: ArrowArrayRef =
            Arc::new(Float64Array::from_iter_values((0..CHUNK_ROWS).map(|i| {
                100.0 + f64::from(u32::try_from(i % 1000).unwrap_or(0)) * 1.5
            })));
        let returnflag: ArrowArrayRef = Arc::new(StringArray::from_iter_values(
            (0..CHUNK_ROWS).map(|i| match i % 3 {
                0 => "A",
                1 => "N",
                _ => "R",
            }),
        ));
        let linestatus: ArrowArrayRef = Arc::new(StringArray::from_iter_values(
            (0..CHUNK_ROWS).map(|i| if i % 2 == 0 { "F" } else { "O" }),
        ));
        let comment: ArrowArrayRef =
            Arc::new(StringArray::from_iter_values((0..CHUNK_ROWS).map(|i| {
                if i % 5 == 0 {
                    "regular express packages"
                } else {
                    "standard delivery"
                }
            })));

        let mut batches = Vec::with_capacity(NUM_CHUNKS);
        for chunk_idx in 0..NUM_CHUNKS {
            let base = (chunk_idx * CHUNK_ROWS) as i64;
            let shipdate = Int32Array::from_iter_values((0..CHUNK_ROWS as i64).map(|off| {
                let g = base + off;
                let scaled = i32::try_from((g * 2500) / TOTAL_ROWS).unwrap_or(0);
                let jitter = i32::try_from(g % 7).unwrap_or(0);
                8000 + scaled + jitter
            }));
            batches.push(RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(shipdate),
                    Arc::clone(&discount),
                    Arc::clone(&quantity),
                    Arc::clone(&ext_price),
                    Arc::clone(&returnflag),
                    Arc::clone(&linestatus),
                    Arc::clone(&comment),
                ],
            )?);
        }
        Ok((schema, batches))
    }

    fn write_lineitem_sf1_parquet(
        path: &Path,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let (schema, chunks) = Self::build_lineitem_sf1_chunks()?;
        let props = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
            .set_dictionary_page_size_limit(64 * 1024)
            .set_max_row_group_row_count(Some(600_000))
            .set_statistics_enabled(EnabledStatistics::Page)
            .build();
        let tmp_path = path.with_extension("parquet.tmp");
        let file = File::create(&tmp_path)?;
        let mut writer = ArrowWriter::try_new(file, schema, Some(props))?;
        for batch in &chunks {
            writer.write(batch)?;
            writer.flush()?;
        }
        writer.close()?;
        std::fs::rename(&tmp_path, path)?;
        Ok(())
    }

    fn write_lineitem_sf1_vortex(
        path: &Path,
        session: &VortexSession,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let (schema, chunks) = Self::build_lineitem_sf1_chunks()?;
        let mut vx_chunks = Vec::with_capacity(chunks.len());
        for b in chunks {
            vx_chunks.push(
                session
                    .arrow()
                    .from_arrow_record_batch(b, schema.as_ref())?,
            );
        }
        let dtype = vx_chunks[0].dtype().clone();
        let session_cloned = session.clone();
        let tmp_path = path.with_extension("vortex.tmp");
        let tmp_clone = tmp_path.clone();
        Self::run_blocking_tokio(move || async move {
            let stream = ArrayStreamAdapter::new(
                dtype,
                futures::stream::iter(vx_chunks.into_iter().map(Ok)),
            );
            let mut f = tokio::fs::File::create(&tmp_clone).await?;
            VortexWriteOptions::new(session_cloned)
                .write(&mut f, stream)
                .await?;
            tokio::io::AsyncWriteExt::flush(&mut f).await?;
            Ok(())
        })?;
        std::fs::rename(&tmp_path, path)?;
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
            DatasetKind::Wide10K => Self::build_wide(10_000, 10_000),
            DatasetKind::LineitemSf1 => Self::build_lineitem(6_000_000),
            DatasetKind::PolarsignalsNested => Self::build_polarsignals(25_000),
        }
    }

    fn lineitem_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("l_shipdate", DataType::Int32, false),
            Field::new("l_discount", DataType::Float64, false),
            Field::new("l_quantity", DataType::Float64, false),
            Field::new("l_extendedprice", DataType::Float64, false),
            Field::new("l_returnflag", DataType::Utf8, false),
            Field::new("l_linestatus", DataType::Utf8, false),
            Field::new("l_comment", DataType::Utf8, false),
        ]))
    }

    fn build_lineitem(
        rows: usize,
    ) -> Result<RecordBatch, Box<dyn std::error::Error + Send + Sync>> {
        let schema = Self::lineitem_schema();
        let rows_i64 = i64::try_from(rows)?;
        let shipdate = Int32Array::from_iter_values((0..rows_i64).map(|i| {
            let scaled = i32::try_from((i * 2500) / rows_i64).unwrap_or(0);
            let jitter = i32::try_from(i % 7).unwrap_or(0);
            8000 + scaled + jitter
        }));
        let discount = Float64Array::from_iter_values(
            (0..rows).map(|i| f64::from(u32::try_from(i % 11).unwrap_or(0)) * 0.01),
        );
        let quantity = Float64Array::from_iter_values(
            (0..rows).map(|i| 1.0 + f64::from(u32::try_from(i % 50).unwrap_or(0))),
        );
        let ext_price = Float64Array::from_iter_values(
            (0..rows).map(|i| 100.0 + f64::from(u32::try_from(i % 1000).unwrap_or(0)) * 1.5),
        );
        let returnflag = StringArray::from_iter_values((0..rows).map(|i| match i % 3 {
            0 => "A",
            1 => "N",
            _ => "R",
        }));
        let linestatus =
            StringArray::from_iter_values((0..rows).map(|i| if i % 2 == 0 { "F" } else { "O" }));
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
        let url =
            StringArray::from_iter_values((0..rows).map(|i| url_pool[i % url_pool.len()].as_str()));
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
        let values =
            Arc::new(Int32Array::from_iter_values((0..total_elems).map(|i| {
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
        let col_arr: ArrowArrayRef = Arc::new(Int32Array::from_iter_values(0..rows_i32));
        let arrays = vec![col_arr; cols];
        Ok(RecordBatch::try_new(schema, arrays)?)
    }

    /// Builds `polarsignals_nested`: `List<Struct<id: i32, samples: List<i64>>>` (`S4` doubly-nested lists).
    fn build_polarsignals(
        parents: usize,
    ) -> Result<RecordBatch, Box<dyn std::error::Error + Send + Sync>> {
        let sample_item = Arc::new(Field::new("item", DataType::Int64, false));
        let samples_field = Field::new("samples", DataType::List(Arc::clone(&sample_item)), false);
        let id_field = Field::new("id", DataType::Int32, false);
        let struct_fields = Fields::from(vec![id_field, samples_field]);
        let frame_item = Arc::new(Field::new(
            "item",
            DataType::Struct(struct_fields.clone()),
            false,
        ));
        let schema = Arc::new(Schema::new(vec![
            Field::new("profile_ts", DataType::Int64, false),
            Field::new(
                "stack_frames",
                DataType::List(Arc::clone(&frame_item)),
                false,
            ),
        ]));

        let mut outer_lengths = Vec::with_capacity(parents);
        let mut total_frames = 0usize;
        for p in 0..parents {
            let n_frames = if p % 17 == 0 { 0 } else { 2 + (p % 7) };
            outer_lengths.push(n_frames);
            total_frames += n_frames;
        }

        let mut frame_ids = Vec::with_capacity(total_frames);
        let mut inner_lengths = Vec::with_capacity(total_frames);
        let mut total_samples = 0usize;
        for f in 0..total_frames {
            frame_ids.push(i32::try_from(1_000 + (f % 512)).unwrap_or(0));
            let n_samples = if f % 13 == 0 { 0 } else { 1 + (f % 8) };
            inner_lengths.push(n_samples);
            total_samples += n_samples;
        }

        let samples_vals: ArrowArrayRef = Arc::new(Int64Array::from_iter_values(
            (0..total_samples as i64).map(|s| 1_700_000_000_000 + s * 10),
        ));
        let inner_offsets = OffsetBuffer::from_lengths(inner_lengths);
        let inner_list: ArrowArrayRef = Arc::new(ListArray::new(
            sample_item,
            inner_offsets,
            samples_vals,
            None,
        ));
        let id_arr: ArrowArrayRef = Arc::new(Int32Array::from(frame_ids));

        let struct_arr: ArrowArrayRef = Arc::new(StructArray::try_new(
            struct_fields,
            vec![id_arr, inner_list],
            None,
        )?);
        let outer_offsets = OffsetBuffer::from_lengths(outer_lengths);
        let outer_list: ArrowArrayRef =
            Arc::new(ListArray::new(frame_item, outer_offsets, struct_arr, None));
        let profile_ts: ArrowArrayRef = Arc::new(Int64Array::from_iter_values(
            (0..parents as i64).map(|p| 1_700_000_000 + p),
        ));

        Ok(RecordBatch::try_new(schema, vec![profile_ts, outer_list])?)
    }
}
