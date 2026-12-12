//! An Iceberg table registered as one `IcebergTable` node runs every feature that addresses the
//! table's rows (late-materialized top-k by row address, sorted probes, and the Vortex zone bloom
//! index) and returns what the same files registered as a directory, and plain DataFusion, do.
#![cfg(feature = "iceberg")]
#![allow(clippy::tests_outside_test_module)]

use std::any::Any;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use bytes::Bytes;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::datasource::MemTable;
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::{ExecutionPlan, collect, displayable};
use datafusion::prelude::{SessionConfig, SessionContext};
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use scandal::compile::ZoneStats;
use scandal::plan::{FieldId, Plan, SortOrder};
use scandal_datafusion::{
    IcebergDataFormat, IcebergPartitionEntry, ScandalExec, ScandalFormat, ScandalObjectEntry,
    ScandalProbeHydrateExec, ScandalTableConfig, ScandalTableProvider, VortexZoneBloomIndex,
    register_scandal_new_rules, register_scandal_rules,
};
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

/// The table's files, written to one store, and their rows.
struct Fixture {
    store: Arc<dyn ObjectStore>,
    objects: Vec<ScandalObjectEntry>,
    batches: Vec<RecordBatch>,
}

impl Fixture {
    async fn new() -> VortexResult<Self> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut objects = Vec::new();
        let mut batches = Vec::new();
        for file in 0..FILES {
            let batch = file_batch(file)?;
            let bytes = write_vortex(&batch)?;
            let path = ObjectPath::from(format!("t/data/{file}.vortex"));
            let len = bytes.len() as u64;
            store
                .put(&path, bytes.into())
                .await
                .map_err(|e| vortex_err!("{e}"))?;
            objects.push(ScandalObjectEntry::with_size(path, len));
            batches.push(batch);
        }
        Ok(Self {
            store,
            objects,
            batches,
        })
    }

    /// The files as a directory.
    async fn directory(&self, config: ScandalTableConfig) -> VortexResult<ScandalTableProvider> {
        ScandalTableProvider::try_from_object_store(
            ScandalFormat::Vortex,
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
            .map(|(object, batch)| {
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
                let mut entry = IcebergPartitionEntry::new(
                    IcebergDataFormat::Vortex,
                    object.clone(),
                    ROWS as u64,
                );
                for i in 0..2 {
                    if let Some(stats) = column(i) {
                        entry = entry.with_column_bounds(FieldId(i), stats);
                    }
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
    use scandal_datafusion::ScandalSortedProbeExec;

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
    let index = Arc::new(
        VortexZoneBloomIndex::try_from_file_batches(
            &schema(),
            &fixture
                .batches
                .iter()
                .map(|batch| vec![batch.clone()])
                .collect::<Vec<_>>(),
            &[1],
            ZONE_ROWS as u64,
            0.001,
        )
        .map_err(|e| vortex_err!("{e}"))?
        .with_io_roi_gate(false),
    );
    // Two keys in the second file's fourth zone, one in no file.
    let (a, b) = (hash(ROWS + 3_100), hash(ROWS + 3_200));
    let sql = format!("SELECT k, h FROM t WHERE h IN ({a}, {b}, 7) ORDER BY k");
    let expected = fixture.oracle(&sql, None).await?;
    vortex_ensure!(expected.len() == 2, "{expected:?}");
    let mut pruned = Vec::new();
    for (name, provider) in [
        (
            "directory",
            fixture
                .directory(ScandalTableConfig::new().with_vortex_bloom_index(Arc::clone(&index)))
                .await?,
        ),
        (
            "iceberg",
            fixture
                .iceberg(ScandalTableConfig::new().with_vortex_bloom_index(Arc::clone(&index)))
                .await?,
        ),
    ] {
        let planned = Planned::new(provider, &sql, None).await?;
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
