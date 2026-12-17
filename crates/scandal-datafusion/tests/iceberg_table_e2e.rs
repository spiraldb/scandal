//! An Iceberg table registered as one `IcebergTable` node runs every feature that addresses the
//! table's rows (late-materialized top-k by row address, sorted probes, and the Vortex zone bloom
//! index) and returns what the same files registered as a directory, and plain DataFusion, do.
#![cfg(feature = "iceberg")]
#![allow(clippy::tests_outside_test_module)]

use std::any::Any;
use std::sync::Arc;

#[cfg(feature = "probe")]
use arrow_array::BooleanArray;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
#[cfg(feature = "probe")]
use arrow_select::filter::filter_record_batch;
use bytes::Bytes;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::datasource::MemTable;
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::{ExecutionPlan, collect, displayable};
use datafusion::prelude::{SessionConfig, SessionContext};
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use scandal::compile::ZoneStats;
#[cfg(feature = "probe")]
use scandal::plan::SortOrder;
use scandal::plan::{FieldOrdinal, Plan};
#[cfg(feature = "probe")]
use scandal_datafusion::ScandalSortedProbeExec;
use scandal_datafusion::{
    IcebergDataFormat, IcebergPartitionEntry, IcebergPuffinLocation, ScandalExec, ScandalFormat,
    ScandalObjectEntry, ScandalProbeHydrateExec, ScandalTableConfig, ScandalTableProvider,
    VortexZoneBloomIndex, register_scandal_new_rules, register_scandal_rules,
};
#[cfg(feature = "probe")]
use scandal_iceberg::PuffinDv;
use vortex::VortexSessionDefault as _;
use vortex_array::IntoArray;
use vortex_array::arrays::ChunkedArray;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_arrow::ArrowSessionExt;
use vortex_buffer::ByteBufferMut;
use vortex_error::{VortexError, VortexResult, vortex_ensure, vortex_err};
use vortex_file::{WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex_io::runtime::single::block_on as vx_block_on;
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

/// Rows per data file.
const ROWS: i64 = 8_192;
/// Rows per Vortex zone: 8 zones per file.
const ZONE_ROWS: usize = 1_024;
const FILES: i64 = 2;

fn schema() -> SchemaRef {
    let mut fields = vec![
        Field::new("k", DataType::Int64, false),
        Field::new("h", DataType::Int64, false),
    ];
    fields.extend((0..4).map(|i| Field::new(format!("p{i}"), DataType::Utf8, false)));
    Arc::new(Schema::new(fields))
}

/// A hash of `k` spread over `0..2^31`, so every zone's `h` bounds span its domain.
const fn hash(k: i64) -> i64 {
    (k.wrapping_mul(2_654_435_761)) & 0x7fff_ffff
}

/// File `file`: `k` sorted, `file * ROWS..(file + 1) * ROWS`; `h` hashes it; `p*` pad the row.
fn file_batch(file: i64) -> VortexResult<RecordBatch> {
    let keys = file * ROWS..(file + 1) * ROWS;
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from_iter_values(keys.clone())),
        Arc::new(Int64Array::from_iter_values(keys.clone().map(hash))),
    ];
    columns.extend((0..4).map(|i| {
        Arc::new(StringArray::from_iter_values(
            keys.clone().map(|k| format!("p{i}_{k}")),
        )) as ArrayRef
    }));
    RecordBatch::try_new(schema(), columns).map_err(|e| vortex_err!("{e}"))
}

fn write_vortex(batch: &RecordBatch) -> VortexResult<Bytes> {
    let session = VortexSession::default();
    let field = Field::new_struct("root", batch.schema().fields().clone(), false);
    let array: ArrayRef = Arc::new(arrow_array::StructArray::from(batch.clone()));
    let st = session.arrow().from_arrow_array(array, &field)?;
    let chunks = (0..st.len())
        .step_by(ZONE_ROWS)
        .map(|start| st.slice(start..(start + ZONE_ROWS).min(st.len())))
        .collect::<VortexResult<Vec<_>>>()?;
    let chunked = ChunkedArray::try_new(chunks, st.dtype().clone())?.into_array();
    let frozen = vx_block_on(|handle| async move {
        let session = session.with_handle(handle);
        let strategy = WriteStrategyBuilder::from_session(&session)
            .with_row_block_size(ZONE_ROWS)
            .with_data_block_target_bytes(None)
            .build();
        let mut out = ByteBufferMut::empty();
        session
            .write_options()
            .disable_editions()
            .with_strategy(strategy)
            .write(&mut out, chunked.to_array_stream())
            .await?;
        Ok::<_, VortexError>(out.freeze())
    })?;
    Ok(Bytes::copy_from_slice(frozen.as_slice()))
}

fn write_parquet(batch: &RecordBatch) -> VortexResult<Bytes> {
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(ZONE_ROWS))
        .set_statistics_enabled(EnabledStatistics::Page)
        .build();
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), Some(props))
        .map_err(|e| vortex_err!("{e}"))?;
    writer.write(batch).map_err(|e| vortex_err!("{e}"))?;
    writer.close().map_err(|e| vortex_err!("{e}"))?;
    Ok(Bytes::from(bytes))
}

/// The table's files, written to one store, their deletion vectors, and their live rows.
struct Fixture {
    format: IcebergDataFormat,
    store: Arc<dyn ObjectStore>,
    objects: Vec<ScandalObjectEntry>,
    deletes: Vec<Option<IcebergPuffinLocation>>,
    batches: Vec<RecordBatch>,
}

impl Fixture {
    async fn new() -> VortexResult<Self> {
        Self::in_format(IcebergDataFormat::Vortex).await
    }

    async fn in_format(format: IcebergDataFormat) -> VortexResult<Self> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut objects = Vec::new();
        let mut batches = Vec::new();
        for file in 0..FILES {
            let batch = file_batch(file)?;
            let (bytes, extension) = match format {
                IcebergDataFormat::Vortex => (write_vortex(&batch)?, "vortex"),
                IcebergDataFormat::Parquet => (write_parquet(&batch)?, "parquet"),
            };
            let path = ObjectPath::from(format!("t/data/{file}.{extension}"));
            let len = bytes.len() as u64;
            store
                .put(&path, bytes.into())
                .await
                .map_err(|e| vortex_err!("{e}"))?;
            objects.push(ScandalObjectEntry::with_size(path, len));
            batches.push(batch);
        }
        Ok(Self {
            format,
            store,
            objects,
            deletes: vec![None; batches.len()],
            batches,
        })
    }

    /// Deletes `rows` of file `file` through a Puffin deletion vector, which only the Iceberg
    /// registration reads.
    #[cfg(feature = "probe")]
    async fn with_deletes(mut self, file: usize, rows: &[u64]) -> VortexResult<Self> {
        let bytes = Bytes::from(PuffinDv::encode(&rows.iter().copied().collect())?);
        let path = ObjectPath::from(format!("t/deletes/{file}.puffin"));
        let len = u32::try_from(bytes.len()).map_err(|e| vortex_err!("{e}"))?;
        self.store
            .put(&path, bytes.into())
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        self.deletes[file] = Some(IcebergPuffinLocation::whole_object(path, len));
        let batch = &self.batches[file];
        let live = BooleanArray::from_iter(
            (0..batch.num_rows() as u64).map(|row| Some(!rows.contains(&row))),
        );
        self.batches[file] = filter_record_batch(batch, &live).map_err(|e| vortex_err!("{e}"))?;
        Ok(self)
    }

    /// The files as a directory.
    async fn directory(&self, config: ScandalTableConfig) -> VortexResult<ScandalTableProvider> {
        ScandalTableProvider::try_from_object_store(
            ScandalFormat::from(self.format),
            Arc::clone(&self.store),
            self.objects.clone(),
            config,
        )
        .await
        .map_err(|e| vortex_err!("{e}"))
    }

    /// The files as the data files of one Iceberg table, with manifest bounds on `k` and `h`.
    async fn iceberg(&self, config: ScandalTableConfig) -> VortexResult<ScandalTableProvider> {
        let bounds = |min: i64, max: i64| {
            ZoneStats::from_raw_bounds(
                Some(Scalar::from(min)),
                Some(Scalar::from(max)),
                Some(0),
                None,
                true,
                &DType::Primitive(PType::I64, Nullability::NonNullable),
            )
        };
        let entries = self
            .objects
            .iter()
            .zip(&self.batches)
            .zip(&self.deletes)
            .map(|((object, batch), deletes)| {
                let column = |i: usize| {
                    batch
                        .column(i)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .map(|values| {
                            let min = values.values().iter().copied().min().unwrap_or(0);
                            let max = values.values().iter().copied().max().unwrap_or(0);
                            bounds(min, max)
                        })
                };
                let mut entry =
                    IcebergPartitionEntry::new(self.format, object.clone(), ROWS as u64);
                for i in 0..2 {
                    if let Some(stats) = column(i) {
                        entry = entry.with_column_bounds(FieldOrdinal(i), stats);
                    }
                }
                if let Some(deletes) = deletes {
                    entry = entry.with_puffin_dv(deletes.clone());
                }
                entry
            });
        let provider = ScandalTableProvider::try_from_iceberg_partitions(
            Arc::clone(&self.store),
            entries,
            config.with_arrow_schema(schema()),
        )
        .await
        .map_err(|e| vortex_err!("{e}"))?;
        vortex_ensure!(
            matches!(provider.table().plan().as_ref(), Plan::Lazy(_)),
            "an Iceberg table registers as one node"
        );
        Ok(provider)
    }

    /// What plain DataFusion returns for `sql` over the files' rows and `dim`.
    /// A bloom index on `h` over the table's rows, its ranges split at the table rows `splits`.
    fn bloom_index(
        &self,
        provider: &ScandalTableProvider,
        splits: &[i64],
    ) -> VortexResult<Arc<VortexZoneBloomIndex>> {
        let table = arrow_select::concat::concat_batches(&schema(), &self.batches)
            .map_err(|e| vortex_err!("{e}"))?;
        let bounds = [Ok(0)]
            .into_iter()
            .chain(splits.iter().map(|&split| usize::try_from(split)))
            .chain([Ok(table.num_rows())])
            .collect::<Result<Vec<usize>, _>>()
            .map_err(|e| vortex_err!("{e}"))?;
        let ranges: Vec<Vec<RecordBatch>> = bounds
            .windows(2)
            .map(|w| vec![table.slice(w[0], w[1] - w[0])])
            .collect();
        let index = VortexZoneBloomIndex::try_from_file_batches(
            provider.table().plan(),
            &schema(),
            &ranges,
            &[1],
            ZONE_ROWS as u64,
            0.001,
        )
        .map_err(|e| vortex_err!("{e}"))?;
        Ok(Arc::new(index.with_io_roi_gate(false)))
    }

    async fn oracle(&self, sql: &str, dim: Option<&RecordBatch>) -> VortexResult<Vec<String>> {
        let ctx = SessionContext::new();
        let facts = MemTable::try_new(schema(), vec![self.batches.clone()])
            .map_err(|e| vortex_err!("{e}"))?;
        ctx.register_table("t", Arc::new(facts))
            .map_err(|e| vortex_err!("{e}"))?;
        if let Some(dim) = dim {
            let dim = MemTable::try_new(dim.schema(), vec![vec![dim.clone()]])
                .map_err(|e| vortex_err!("{e}"))?;
            ctx.register_table("dim", Arc::new(dim))
                .map_err(|e| vortex_err!("{e}"))?;
        }
        let batches = ctx
            .sql(sql)
            .await
            .map_err(|e| vortex_err!("{e}"))?
            .collect()
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        rows(&batches)
    }
}

/// A query planned over one table provider.
struct Planned {
    ctx: SessionContext,
    plan: Arc<dyn ExecutionPlan>,
}

impl Planned {
    async fn new(
        provider: ScandalTableProvider,
        sql: &str,
        dim: Option<&RecordBatch>,
    ) -> VortexResult<Self> {
        let state = register_scandal_new_rules(register_scandal_rules(
            SessionStateBuilder::new()
                .with_config(SessionConfig::new().with_target_partitions(4))
                .with_default_features(),
        ))
        .build();
        let ctx = SessionContext::new_with_state(state);
        ctx.register_table("t", Arc::new(provider))
            .map_err(|e| vortex_err!("{e}"))?;
        if let Some(dim) = dim {
            let dim = MemTable::try_new(dim.schema(), vec![vec![dim.clone()]])
                .map_err(|e| vortex_err!("{e}"))?;
            ctx.register_table("dim", Arc::new(dim))
                .map_err(|e| vortex_err!("{e}"))?;
        }
        let plan = ctx
            .sql(sql)
            .await
            .map_err(|e| vortex_err!("{e}"))?
            .create_physical_plan()
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        Ok(Self { ctx, plan })
    }

    fn nodes<T: ExecutionPlan + 'static>(&self) -> Vec<Arc<T>> {
        let mut nodes = Vec::new();
        let _ = self.plan.apply(|node| {
            let raw: Arc<dyn Any + Send + Sync> = Arc::clone(node) as _;
            if let Ok(node) = Arc::downcast::<T>(raw) {
                nodes.push(node);
            }
            Ok(TreeNodeRecursion::Continue)
        });
        nodes
    }

    fn display(&self) -> String {
        displayable(self.plan.as_ref()).indent(true).to_string()
    }

    async fn rows(&self) -> VortexResult<Vec<String>> {
        let batches = collect(Arc::clone(&self.plan), self.ctx.task_ctx())
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        rows(&batches)
    }
}

fn rows(batches: &[RecordBatch]) -> VortexResult<Vec<String>> {
    let mut rows = Vec::new();
    for batch in batches {
        for r in 0..batch.num_rows() {
            let cols = (0..batch.num_columns())
                .map(|c| arrow_cast::display::array_value_to_string(batch.column(c).as_ref(), r))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| vortex_err!("{e}"))?;
            rows.push(cols.join("|"));
        }
    }
    Ok(rows)
}

/// Late-materialized top-k: the narrow scan addresses its winners by table row number, which
/// the hydration reads back from the part of the table holding each, across both files.
#[tokio::test(flavor = "multi_thread")]
async fn top_k_by_row_address() -> VortexResult<()> {
    let fixture = Fixture::new().await?;
    let sql = "SELECT k, p0, p1, p2, p3 FROM t ORDER BY h DESC LIMIT 7";
    let expected = fixture.oracle(sql, None).await?;
    vortex_ensure!(
        winners_in(&expected, 0) && winners_in(&expected, 1),
        "the winners must come from both files: {expected:?}"
    );
    for (name, provider) in [
        (
            "directory",
            fixture.directory(ScandalTableConfig::new()).await?,
        ),
        ("iceberg", fixture.iceberg(ScandalTableConfig::new()).await?),
    ] {
        let planned = Planned::new(provider, sql, None).await?;
        let hydrates = planned.nodes::<ScandalProbeHydrateExec>();
        vortex_ensure!(
            hydrates.len() == 1,
            "{name}: expected a late-materialized top-k:\n{}",
            planned.display()
        );
        let actual = planned.rows().await?;
        vortex_ensure!(actual == expected, "{name}: {actual:?} != {expected:?}");
        vortex_ensure!(hydrates[0].telemetry().rows_hydrated == 7, "{name}");
    }
    Ok(())
}

/// Sorted probes: each data file is probed as its own sorted run, galloping past the zones no
/// key can be in.
#[cfg(feature = "probe")]
#[tokio::test(flavor = "multi_thread")]
async fn sorted_probe_runs_per_file() -> VortexResult<()> {
    let fixture = Fixture::new().await?;
    // Keys in one zone of each file, and one in no file.
    let keys: Vec<i64> = vec![100, 101, 5_000, ROWS + 7_000, ROWS + 7_001, 10 * ROWS];
    let dim = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("b", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(keys))],
    )
    .map_err(|e| vortex_err!("{e}"))?;
    let sql = "SELECT k, p0 FROM t WHERE k IN (SELECT b FROM dim) ORDER BY k";
    let expected = fixture.oracle(sql, Some(&dim)).await?;
    vortex_ensure!(expected.len() == 5, "{expected:?}");
    let config = || ScandalTableConfig::new().with_sort_order("k", SortOrder::ascending_sql());
    for (name, provider) in [
        ("directory", fixture.directory(config()).await?),
        ("iceberg", fixture.iceberg(config()).await?),
    ] {
        let planned = Planned::new(provider, sql, Some(&dim)).await?;
        let probes = planned.nodes::<ScandalSortedProbeExec>();
        vortex_ensure!(
            probes.len() == 1,
            "{name}: expected a sorted probe:\n{}",
            planned.display()
        );
        let actual = planned.rows().await?;
        vortex_ensure!(actual == expected, "{name}: {actual:?} != {expected:?}");
        let telemetry = probes[0].telemetry();
        vortex_ensure!(telemetry.zones_skipped > 0, "{name}: {telemetry:?}");
    }
    Ok(())
}

/// The Vortex zone bloom index, keyed by the table's row ranges, prunes the zones of either
/// file whose filters hold none of the keys, whichever way the files are registered.
#[tokio::test(flavor = "multi_thread")]
async fn bloom_index_by_row_range() -> VortexResult<()> {
    let fixture = Fixture::new().await?;
    // Two keys in the second file's fourth zone, one in no file.
    let (a, b) = (hash(ROWS + 3_100), hash(ROWS + 3_200));
    let sql = format!("SELECT k, h FROM t WHERE h IN ({a}, {b}, 7) ORDER BY k");
    let expected = fixture.oracle(&sql, None).await?;
    vortex_ensure!(expected.len() == 2, "{expected:?}");
    let mut pruned = Vec::new();
    for (name, provider) in [
        (
            "directory",
            fixture.directory(ScandalTableConfig::new()).await?,
        ),
        ("iceberg", fixture.iceberg(ScandalTableConfig::new()).await?),
    ] {
        let index = fixture.bloom_index(&provider, &[ROWS])?;
        let planned = Planned::new(provider.with_vortex_bloom_index(index), &sql, None).await?;
        let scans = planned.nodes::<ScandalExec>();
        vortex_ensure!(scans.len() == 1, "{name}:\n{}", planned.display());
        let actual = planned.rows().await?;
        vortex_ensure!(actual == expected, "{name}: {actual:?} != {expected:?}");
        let telemetry = scans[0]
            .runtime_bloom()
            .map(|bloom| bloom.telemetry())
            .unwrap_or_default();
        // Fifteen of the sixteen zones hold neither key.
        vortex_ensure!(
            telemetry.zones_pruned_by_index >= 14,
            "{name}: {telemetry:?}"
        );
        pruned.push(telemetry.zones_pruned_by_index);
    }
    vortex_ensure!(pruned[0] == pruned[1], "{pruned:?}");
    Ok(())
}

/// A bloom index whose ranges straddle the files serves each file from every range it overlaps:
/// the first file spans the first two ranges, the second file the last two.
#[tokio::test(flavor = "multi_thread")]
async fn bloom_index_ranges_need_not_match_files() -> VortexResult<()> {
    let fixture = Fixture::new().await?;
    let provider = fixture.iceberg(ScandalTableConfig::new()).await?;
    let index = fixture.bloom_index(&provider, &[ROWS / 2, ROWS * 3 / 2])?;
    // One key in each of the second file's ranges, one in no file.
    let (a, b) = (hash(ROWS + 3_100), hash(ROWS + 6_000));
    let sql = format!("SELECT k, h FROM t WHERE h IN ({a}, {b}, 7) ORDER BY k");
    let expected = fixture.oracle(&sql, None).await?;
    vortex_ensure!(expected.len() == 2, "{expected:?}");
    let planned = Planned::new(provider.with_vortex_bloom_index(index), &sql, None).await?;
    let actual = planned.rows().await?;
    vortex_ensure!(actual == expected, "{actual:?} != {expected:?}");
    let telemetry = planned
        .nodes::<ScandalExec>()
        .first()
        .and_then(|scan| scan.runtime_bloom())
        .map(|bloom| bloom.telemetry())
        .unwrap_or_default();
    // Fourteen of the sixteen zones hold neither key, on both sides of every range boundary.
    vortex_ensure!(telemetry.zones_pruned_by_index >= 13, "{telemetry:?}");
    Ok(())
}

/// Whether any of `rows` (each starting with `k`) is in file `file`.
fn winners_in(rows: &[String], file: i64) -> bool {
    rows.iter().any(|row| {
        row.split('|')
            .next()
            .and_then(|k| k.parse::<i64>().ok())
            .is_some_and(|k| (file * ROWS..(file + 1) * ROWS).contains(&k))
    })
}

/// The `n` rows of file `file` with the highest `h`, as file-local row numbers.
#[cfg(feature = "probe")]
fn top_rows(file: i64, n: usize) -> Vec<u64> {
    let mut rows: Vec<u64> = (0..ROWS as u64).collect();
    rows.sort_by_key(|&row| std::cmp::Reverse(hash(file * ROWS + row as i64)));
    rows.truncate(n);
    rows
}

/// Late-materialized top-k and sorted probes run on a table whose deletion vectors delete rows,
/// and return what plain DataFusion does: the second file's best rows by `h` are deleted, and so
/// are most of the keys probed for.
#[cfg(feature = "probe")]
#[tokio::test(flavor = "multi_thread")]
async fn deletion_vectors_apply_to_row_addressed_features() -> VortexResult<()> {
    let deleted = top_rows(1, 5);
    let fixture = Fixture::new().await?.with_deletes(1, &deleted).await?;

    let top_k = "SELECT k, p0, p1, p2, p3 FROM t ORDER BY h DESC LIMIT 7";
    let expected = fixture.oracle(top_k, None).await?;
    let planned = Planned::new(
        fixture.iceberg(ScandalTableConfig::new()).await?,
        top_k,
        None,
    )
    .await?;
    vortex_ensure!(
        planned.nodes::<ScandalProbeHydrateExec>().len() == 1,
        "late materialization runs:\n{}",
        planned.display()
    );
    let actual = planned.rows().await?;
    vortex_ensure!(actual == expected, "{actual:?} != {expected:?}");

    // The deleted rows' keys, and two live ones.
    let keys: Vec<i64> = deleted
        .iter()
        .map(|&row| ROWS + row as i64)
        .chain([3, ROWS + 4_000])
        .collect();
    let dim = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("b", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(keys))],
    )
    .map_err(|e| vortex_err!("{e}"))?;
    let probe = "SELECT k, p0 FROM t WHERE k IN (SELECT b FROM dim) ORDER BY k";
    let expected = fixture.oracle(probe, Some(&dim)).await?;
    vortex_ensure!(
        expected.len() + deleted.len() == 7 || deleted.contains(&4_000),
        "{expected:?}"
    );
    let config = ScandalTableConfig::new().with_sort_order("k", SortOrder::ascending_sql());
    let planned = Planned::new(fixture.iceberg(config).await?, probe, Some(&dim)).await?;
    vortex_ensure!(
        planned.nodes::<ScandalSortedProbeExec>().len() == 1,
        "the sorted probe runs:\n{}",
        planned.display()
    );
    let actual = planned.rows().await?;
    vortex_ensure!(actual == expected, "{actual:?} != {expected:?}");
    Ok(())
}

/// Deferred row groups must see the deletion vector in their local coordinates.
/// Include deleted keys both inside and outside the build set to exercise both joins.
#[cfg(feature = "probe")]
#[tokio::test(flavor = "multi_thread")]
async fn sorted_probes_apply_deletes_across_parquet_row_groups() -> VortexResult<()> {
    let fixture = Fixture::in_format(IcebergDataFormat::Parquet)
        .await?
        .with_deletes(1, &[0, 1_023, 1_024, 4_001, 8_191])
        .await?;
    let dim = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("b", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![
            3,
            ROWS,
            ROWS + 1_024,
            ROWS + 4_000,
            ROWS + 8_191,
        ]))],
    )
    .map_err(|e| vortex_err!("{e}"))?;
    for sql in [
        "SELECT k, p0 FROM t WHERE k IN (SELECT b FROM dim) ORDER BY k",
        "SELECT k FROM t WHERE k NOT IN (SELECT b FROM dim) ORDER BY k",
    ] {
        let expected = fixture.oracle(sql, Some(&dim)).await?;
        let config = ScandalTableConfig::new().with_sort_order("k", SortOrder::ascending_sql());
        let planned = Planned::new(fixture.iceberg(config).await?, sql, Some(&dim)).await?;
        vortex_ensure!(
            planned.nodes::<ScandalSortedProbeExec>().len() == 1,
            "{sql}: expected a sorted probe:\n{}",
            planned.display()
        );
        let actual = planned.rows().await?;
        vortex_ensure!(
            actual == expected,
            "{sql}: live rows differ from DataFusion"
        );
    }
    Ok(())
}

/// A data file the manifest prunes becomes an empty part that keeps its rows, so the bloom
/// index still finds the other file's range.
#[tokio::test(flavor = "multi_thread")]
async fn manifest_pruned_files_keep_their_rows() -> VortexResult<()> {
    let fixture = Fixture::new().await?;
    let (a, b) = (hash(ROWS + 3_100), hash(ROWS + 3_200));
    let bloom = format!("SELECT k, h FROM t WHERE k >= {ROWS} AND h IN ({a}, {b}, 7) ORDER BY k");
    let expected = fixture.oracle(&bloom, None).await?;
    vortex_ensure!(expected.len() == 2, "{expected:?}");
    let provider = fixture.iceberg(ScandalTableConfig::new()).await?;
    let index = fixture.bloom_index(&provider, &[ROWS])?;
    let planned = Planned::new(provider.with_vortex_bloom_index(index), &bloom, None).await?;
    let actual = planned.rows().await?;
    vortex_ensure!(actual == expected, "{actual:?} != {expected:?}");
    let scans = planned.nodes::<ScandalExec>();
    let telemetry = scans
        .first()
        .and_then(|scan| scan.runtime_bloom())
        .map(|bloom| bloom.telemetry())
        .unwrap_or_default();
    // Seven of the second file's eight zones hold neither key.
    vortex_ensure!(telemetry.zones_pruned_by_index >= 6, "{telemetry:?}");
    Ok(())
}

/// An Iceberg table with no data files registers from its schema and holds no rows.
#[tokio::test(flavor = "multi_thread")]
async fn an_empty_table_registers_from_its_schema() -> VortexResult<()> {
    let provider = ScandalTableProvider::try_from_iceberg_partitions(
        Arc::new(InMemory::new()),
        Vec::new(),
        ScandalTableConfig::new().with_arrow_schema(schema()),
    )
    .await
    .map_err(|e| vortex_err!("{e}"))?;
    let planned = Planned::new(provider, "SELECT COUNT(*), MAX(k) FROM t", None).await?;
    let actual = planned.rows().await?;
    vortex_ensure!(actual == ["0|"], "{actual:?}");
    Ok(())
}
