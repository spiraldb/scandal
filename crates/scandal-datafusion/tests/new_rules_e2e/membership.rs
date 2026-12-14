//! A build set can hit a false positive on any key. Compare actual rejections
//! with the filters themselves, independently of predicate translation.
use super::{
    build_non_monotonic_uuid_fact_batch, collect_nodes_of_type, format_batches_canonical,
    make_scandal_ctx, write_vortex_bytes,
};
use scandal_datafusion::{
    ScandalExec, ScandalFormat, ScandalProbeHydrateExec, ScandalTableConfig, ScandalTableProvider,
    VortexZoneBloomIndex,
};
use std::error::Error;
use std::fs::File;
use std::path::Path;
use std::sync::Arc;
use tempfile::TempDir;

use arrow_array::{Array, FixedSizeBinaryArray, RecordBatch, StringArray};
use parquet::bloom_filter::Sbbf;
use parquet::file::properties::ReaderProperties;
use parquet::file::reader::FileReader;
use parquet::file::serialized_reader::{ReadOptionsBuilder, SerializedFileReader};
use vortex_error::{VortexResult, vortex_err};

fn keys(batch: &RecordBatch, column: usize) -> VortexResult<Vec<&[u8]>> {
    let array = batch.column(column);
    if let Some(binary) = array.as_any().downcast_ref::<FixedSizeBinaryArray>() {
        return Ok(binary.iter().flatten().collect());
    }
    let Some(text) = array.as_any().downcast_ref::<StringArray>() else {
        return Err(vortex_err!("unexpected UUID fixture type"));
    };
    Ok(text.iter().flatten().map(str::as_bytes).collect())
}

pub(super) fn expected_rejections(
    file: Option<&Path>,
    facts: &RecordBatch,
    build: &RecordBatch,
    column: usize,
    zone_rows: usize,
) -> VortexResult<u64> {
    let probes = keys(build, column)?;
    let absent = |filter: &Sbbf| probes.iter().all(|&key| !filter.check(key));
    let mut rejected = 0;
    if let Some(path) = file {
        let options = ReadOptionsBuilder::new()
            .with_page_index()
            .with_reader_properties(
                ReaderProperties::builder()
                    .set_read_bloom_filter(true)
                    .build(),
            )
            .build();
        let reader = SerializedFileReader::new_with_options(File::open(path)?, options)
            .map_err(|e| vortex_err!("{e}"))?;
        for i in 0..reader.num_row_groups() {
            let group = reader.get_row_group(i).map_err(|e| vortex_err!("{e}"))?;
            let filter = group
                .get_column_bloom_filter(column)
                .ok_or_else(|| vortex_err!("missing filter {i}"))?;
            // Parquet records the number of rejected page zones. The
            // fixture uses equal page boundaries on all projected columns.
            if absent(filter) {
                let pages = reader
                    .metadata()
                    .page_index()
                    .and_then(|index| index.offset_index(i, column))
                    .ok_or_else(|| vortex_err!("missing offset index"))?;
                rejected += pages.page_locations().len() as u64;
            }
        }
    } else {
        for zone in keys(facts, column)?.chunks(zone_rows) {
            let mut filter =
                Sbbf::new_with_ndv_fpp(zone.len() as u64, 0.001).map_err(|e| vortex_err!("{e}"))?;
            for &key in zone {
                filter.insert(key);
            }
            rejected += u64::from(absent(&filter));
        }
    }
    Ok(rejected)
}

#[tokio::test]
async fn incompatible_field_order_cannot_exclude_a_match() -> Result<(), Box<dyn Error>> {
    let facts = build_non_monotonic_uuid_fact_batch(2, 4096)?;
    // Swap two int64 columns. The amount 10 is absent from hash_id.
    let swapped = facts.project(&[0, 1, 3, 2, 4])?;
    let batches = [vec![swapped.clone()]];
    let dir = TempDir::new()?;
    let path = dir.path().join("facts.vortex");
    std::fs::write(
        &path,
        write_vortex_bytes(&super::make_vortex_writer_session(), &facts, 4096)?,
    )?;
    let provider = ScandalTableProvider::try_from_local_path(
        ScandalFormat::Vortex,
        &path,
        ScandalTableConfig::default(),
    )
    .await?;
    let index = |schema: &arrow_schema::Schema| {
        VortexZoneBloomIndex::try_from_file_batches(
            provider.table().plan(),
            schema,
            &batches,
            &[3],
            4096,
            0.001,
        )
    };
    assert!(index(&facts.schema()).is_err());
    let wrong = index(&swapped.schema())?.with_io_roi_gate(false);
    let provider = provider.with_vortex_bloom_index(Arc::new(wrong));
    let ctx = make_scandal_ctx(1);
    ctx.register_table("facts", Arc::new(provider))?;
    let plan = ctx
        .sql("SELECT amount FROM facts WHERE amount = 10")
        .await?
        .create_physical_plan()
        .await?;
    let scans = collect_nodes_of_type::<ScandalExec>(&plan);
    assert_eq!(scans.len(), 1);
    assert!(scans[0].config().vortex_bloom_index.is_none());
    let rows = datafusion::physical_plan::collect(plan, ctx.task_ctx()).await?;
    assert_eq!(format_batches_canonical(&rows)?, vec!["10"]);
    Ok(())
}

#[tokio::test]
async fn physical_reordering_preserves_both_projection_and_membership() -> Result<(), Box<dyn Error>>
{
    let facts = build_non_monotonic_uuid_fact_batch(2, 4096)?;
    let swapped = facts.project(&[0, 1, 3, 2, 4])?;
    let dir = TempDir::new()?;
    let path = dir.path().join("facts.vortex");
    std::fs::write(
        &path,
        write_vortex_bytes(&super::make_vortex_writer_session(), &swapped, 4096)?,
    )?;
    for indexed in [false, true] {
        let config = ScandalTableConfig::default().with_arrow_schema(facts.schema());
        let mut provider =
            ScandalTableProvider::try_from_local_path(ScandalFormat::Vortex, &path, config).await?;
        if indexed {
            let index = VortexZoneBloomIndex::try_from_file_batches(
                provider.table().plan(),
                &facts.schema(),
                &[vec![facts.clone()]],
                &[2, 3],
                4096,
                0.001,
            )?;
            provider = provider.with_vortex_bloom_index(Arc::new(index.with_io_roi_gate(false)));
        }
        let ctx = make_scandal_ctx(1);
        ctx.register_table("facts", Arc::new(provider))?;
        for projection in ["amount", "amount, hash_id"] {
            let sql = format!("SELECT {projection} FROM facts WHERE amount = 10");
            let rows = ctx.sql(&sql).await?.collect().await?;
            let expected = if projection == "amount" {
                "10".to_string()
            } else {
                format!(
                    "10|{}",
                    facts
                        .column(2)
                        .as_any()
                        .downcast_ref::<arrow_array::Int64Array>()
                        .ok_or("bad fixture")?
                        .value(10)
                )
            };
            assert_eq!(
                format_batches_canonical(&rows)?,
                vec![expected],
                "{indexed}, {sql}"
            );
        }
        let query = ctx
            .sql("SELECT * FROM facts ORDER BY hash_id LIMIT 1")
            .await?
            .create_physical_plan()
            .await?;
        assert_eq!(
            collect_nodes_of_type::<ScandalProbeHydrateExec>(&query).len(),
            1
        );
        let rows = datafusion::physical_plan::collect(query, ctx.task_ctx()).await?;
        assert_eq!(
            format_batches_canonical(&rows)?,
            format_batches_canonical(&[facts.slice(0, 1)])?
        );
    }
    Ok(())
}

#[tokio::test]
async fn equal_length_reordered_roots_cannot_share_a_filter() -> Result<(), Box<dyn Error>> {
    let facts = build_non_monotonic_uuid_fact_batch(2, 4096)?;
    let reversed = arrow_select::concat::concat_batches(
        &facts.schema(),
        &[facts.slice(4096, 4096), facts.slice(0, 4096)],
    )?;
    let dir = TempDir::new()?;
    let original = dir.path().join("original.vortex");
    let reordered = dir.path().join("reordered.vortex");
    let session = super::make_vortex_writer_session();
    for (path, batch) in [(&original, &facts), (&reordered, &reversed)] {
        std::fs::write(path, write_vortex_bytes(&session, batch, 4096)?)?;
    }
    let provider = ScandalTableProvider::try_from_local_path(
        ScandalFormat::Vortex,
        &original,
        ScandalTableConfig::default(),
    )
    .await?;
    let index = VortexZoneBloomIndex::try_from_file_batches(
        provider.table().plan(),
        &facts.schema(),
        &[vec![facts]],
        &[3],
        4096,
        0.001,
    )?
    .with_io_roi_gate(false);
    let other = ScandalTableProvider::try_from_local_path(
        ScandalFormat::Vortex,
        &reordered,
        ScandalTableConfig::default().with_vortex_bloom_index(Arc::new(index)),
    )
    .await?;
    let ctx = make_scandal_ctx(1);
    ctx.register_table("facts", Arc::new(other))?;
    let plan = ctx
        .sql("SELECT amount FROM facts WHERE amount = 10")
        .await?
        .create_physical_plan()
        .await?;
    let scans = collect_nodes_of_type::<ScandalExec>(&plan);
    assert_eq!(scans.len(), 1);
    assert!(scans[0].config().vortex_bloom_index.is_none());
    let rows = datafusion::physical_plan::collect(plan, ctx.task_ctx()).await?;
    assert_eq!(format_batches_canonical(&rows)?, vec!["10"]);
    Ok(())
}
