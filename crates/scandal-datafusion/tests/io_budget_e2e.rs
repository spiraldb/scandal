//! Pins the object-store reads each scan path makes: GET count and bytes, per format, for a
//! file registered with cached metadata and one opened lazily at scan time. Layers that change
//! how formats open files must keep these numbers or justify the change here.
#![allow(clippy::tests_outside_test_module, clippy::cast_possible_truncation)]

use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use bytes::Bytes;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{
    CopyOptions, GetOptions, GetRange, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use scandal_datafusion::{
    ScandalFormat, ScandalObjectEntry, ScandalTableConfig, ScandalTableProvider,
    register_scandal_rules,
};
use vortex_array::IntoArray;
use vortex_array::aggregate_fn::session::AggregateFnSession;
use vortex_array::arrays::ChunkedArray;
use vortex_array::dtype::session::DTypeSession;
use vortex_array::memory::MemorySession;
use vortex_array::optimizer::kernels::KernelSession;
use vortex_array::scalar_fn::session::ScalarFnSession;
use vortex_array::session::ArraySession;
use vortex_arrow::ArrowSessionExt;
use vortex_buffer::ByteBufferMut;
use vortex_error::{VortexError, VortexResult, vortex_err};
use vortex_expr::stats::StatsSession;
use vortex_file::{WriteOptionsSessionExt, WriteStrategyBuilder, register_default_encodings};
use vortex_io::runtime::single::block_on as vx_block_on;
use vortex_io::session::{RuntimeSession, RuntimeSessionExt};
use vortex_layout::session::LayoutSession;
use vortex_session::VortexSession;

#[path = "io_budget_e2e/bindings.rs"]
mod bindings;
#[path = "io_budget_e2e/skew.rs"]
mod skew;

fn make_vortex_writer_session() -> VortexSession {
    let session = VortexSession::empty()
        .with::<DTypeSession>()
        .with::<ArraySession>()
        .with::<KernelSession>()
        .with::<LayoutSession>()
        .with::<ScalarFnSession>()
        .with::<StatsSession>()
        .with::<AggregateFnSession>()
        .with::<MemorySession>()
        .with::<RuntimeSession>();
    vortex_expr::initialize(&session);
    vortex_functions::initialize(&session);
    vortex_layout::initialize(&session);
    vortex_scan::initialize(&session);
    register_default_encodings(&session);
    session
}

fn write_parquet_bytes(batch: &RecordBatch, max_rg_rows: usize) -> VortexResult<Bytes> {
    let props = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_max_row_group_row_count(Some(max_rg_rows))
        .set_data_page_row_count_limit(2_048)
        .build();
    let mut buf = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buf, batch.schema(), Some(props))
        .map_err(|e| vortex_err!("{e}"))?;
    let mut offset = 0usize;
    while offset < batch.num_rows() {
        let len = (batch.num_rows() - offset).min(max_rg_rows);
        writer
            .write(&batch.slice(offset, len))
            .map_err(|e| vortex_err!("{e}"))?;
        offset += len;
    }
    writer.close().map_err(|e| vortex_err!("{e}"))?;
    Ok(Bytes::from(buf))
}

fn write_vortex_bytes(
    session: &VortexSession,
    batch: &RecordBatch,
    zone_rows: usize,
) -> VortexResult<Bytes> {
    let struct_field = Field::new_struct("root", batch.schema().fields().clone(), false);
    let struct_arrow: arrow_array::ArrayRef =
        Arc::new(arrow_array::StructArray::from(batch.clone()));
    let st = session
        .arrow()
        .from_arrow_array(struct_arrow, &struct_field)?;

    let mut chunks = Vec::new();
    let mut pos = 0usize;
    while pos < st.len() {
        let end = (pos + zone_rows).min(st.len());
        chunks.push(st.slice(pos..end)?);
        pos = end;
    }
    let chunked = ChunkedArray::try_new(chunks, st.dtype().clone())?.into_array();

    let sess = session.clone();
    let frozen = vx_block_on(|handle| async move {
        let sess = sess.with_handle(handle);
        let strategy = WriteStrategyBuilder::from_session(&sess)
            .with_row_block_size(zone_rows)
            .with_data_block_target_bytes(None)
            .build();
        let mut out = ByteBufferMut::empty();
        sess.write_options()
            .disable_editions()
            .with_strategy(strategy)
            .write(&mut out, chunked.to_array_stream())
            .await?;
        Ok::<_, VortexError>(out.freeze())
    })?;
    Ok(Bytes::copy_from_slice(frozen.as_slice()))
}

#[derive(Debug)]
struct CountingObjectStore {
    inner: InMemory,
    omit_validators: bool,
    gate: Option<Arc<skew::FooterGate>>,
    suffixes: AtomicUsize,
    gets: AtomicUsize,
    heads: AtomicUsize,
    recorded_ranges: parking_lot::Mutex<Vec<(String, Range<u64>)>>,
}

impl CountingObjectStore {
    fn new() -> Self {
        Self {
            inner: InMemory::new(),
            omit_validators: false,
            gate: None,
            suffixes: AtomicUsize::new(0),
            gets: AtomicUsize::new(0),
            heads: AtomicUsize::new(0),
            recorded_ranges: parking_lot::Mutex::new(Vec::new()),
        }
    }

    /// HEADs, GETs and bytes so far.
    fn snapshot(&self) -> Io {
        Io {
            heads: self.heads.load(Ordering::Acquire),
            gets: self.gets.load(Ordering::Acquire),
            bytes: self
                .recorded_ranges
                .lock()
                .iter()
                .map(|(_, r)| r.end - r.start)
                .sum(),
        }
    }

    /// HEADs, GETs and bytes since `before`.
    fn since(&self, before: Io) -> Io {
        let now = self.snapshot();
        Io {
            heads: now.heads - before.heads,
            gets: now.gets - before.gets,
            bytes: now.bytes - before.bytes,
        }
    }
}

impl fmt::Display for CountingObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CountingObjectStore")
    }
}

#[async_trait]
impl ObjectStore for CountingObjectStore {
    async fn put_opts(
        &self,
        location: &ObjectPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjectPath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        if options.head {
            // A HEAD (object metadata) transfers no body.
            self.heads.fetch_add(1, Ordering::AcqRel);
            return self.inner.get_opts(location, options).await;
        }
        if matches!(options.range, Some(GetRange::Suffix(_))) {
            self.suffixes.fetch_add(1, Ordering::AcqRel);
        }
        self.gets.fetch_add(1, Ordering::AcqRel);
        if let Some(gate) = &self.gate {
            gate.before_read(location).await;
        }
        let mut res = self.inner.get_opts(location, options).await?;
        if self.omit_validators {
            res.meta.version = None;
            res.meta.e_tag = None;
        }
        if let Some(gate) = &self.gate {
            gate.after_read(location, &res.range);
        }
        self.recorded_ranges
            .lock()
            .push((location.to_string(), res.range.clone()));
        Ok(res)
    }

    async fn get_ranges(
        &self,
        location: &ObjectPath,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        self.gets.fetch_add(ranges.len(), Ordering::AcqRel);
        if let Some(gate) = &self.gate {
            gate.before_read(location).await;
        }
        let data = self.inner.get_ranges(location, ranges).await?;
        {
            let mut guard = self.recorded_ranges.lock();
            for r in ranges {
                if let Some(gate) = &self.gate {
                    gate.after_read(location, r);
                }
                guard.push((location.to_string(), r.clone()));
            }
        }
        Ok(data)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<ObjectPath>>,
    ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

fn make_scandal_ctx(partitions: usize) -> SessionContext {
    let cfg = SessionConfig::new().with_target_partitions(partitions);
    let state = register_scandal_rules(
        SessionStateBuilder::new()
            .with_config(cfg)
            .with_default_features(),
    )
    .build();
    SessionContext::new_with_state(state)
}

const ROWS: i64 = 64 * 1024;
/// Rows per Parquet row group and per Vortex zone; Parquet pages hold 2,048 rows.
const GROUP_ROWS: usize = 8 * 1024;
/// A filter that keeps rows of one row group / zone (the fourth of eight).
const QUERY: &str = "SELECT SUM(a) FROM t WHERE k BETWEEN 24576 AND 24600";

fn batch() -> VortexResult<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
        Field::new("c", DataType::Int64, false),
    ]));
    let k: Vec<i64> = (0..ROWS).collect();
    let col = |m: i64| {
        Arc::new(Int64Array::from(
            k.iter().map(|v| v * m + 7).collect::<Vec<_>>(),
        ))
    };
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(k.clone())),
            col(3),
            col(5),
            col(11),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))
}

/// Requests made and bytes read over some span.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Io {
    heads: usize,
    gets: usize,
    bytes: u64,
}

/// What a table reads: while registering, and while running [`QUERY`] twice.
#[derive(Debug, PartialEq, Eq)]
struct Reads {
    register: Io,
    first_query: Io,
    second_query: Io,
}

async fn measure(fmt: ScandalFormat, lazy: bool) -> VortexResult<Reads> {
    let batch = batch()?;
    let store = Arc::new(CountingObjectStore::new());
    let (path, bytes) = match fmt {
        ScandalFormat::Parquet => (
            ObjectPath::from("t.parquet"),
            write_parquet_bytes(&batch, GROUP_ROWS)?,
        ),
        _ => (
            ObjectPath::from("t.vortex"),
            write_vortex_bytes(&make_vortex_writer_session(), &batch, GROUP_ROWS)?,
        ),
    };
    let len = bytes.len() as u64;
    store
        .put(&path, bytes.into())
        .await
        .map_err(|e| vortex_err!("{e}"))?;
    let dyn_store: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
    let entry = ScandalObjectEntry::with_size(path, len);
    let before = store.snapshot();
    let provider = if lazy {
        ScandalTableProvider::try_from_lazy_files(
            fmt,
            batch.schema(),
            dyn_store,
            vec![entry],
            ScandalTableConfig::new(),
        )
    } else {
        ScandalTableProvider::try_from_object_store(
            fmt,
            dyn_store,
            vec![entry],
            ScandalTableConfig::new(),
        )
        .await
    }
    .map_err(|e| vortex_err!("{e}"))?;
    let register = store.since(before);
    // An absolute range against a stale caller size could fetch the wrong tail.
    assert_eq!(store.suffixes.load(Ordering::Acquire), usize::from(!lazy));
    let ctx = make_scandal_ctx(4);
    ctx.register_table("t", Arc::new(provider))
        .map_err(|e| vortex_err!("{e}"))?;
    let run = async || -> VortexResult<Io> {
        let before = store.snapshot();
        let rows = ctx
            .sql(QUERY)
            .await
            .map_err(|e| vortex_err!("{e}"))?
            .collect()
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        Ok(store.since(before))
    };
    let first_query = run().await?;
    let second_query = run().await?;
    Ok(Reads {
        register,
        first_query,
        second_query,
    })
}

/// The reads every registration and scan path makes today. A change here is a change in I/O:
/// update the table only with a reason.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scan_paths_read_what_they_did() -> VortexResult<()> {
    let mut seen = Vec::new();
    for (fmt, lazy) in [
        (ScandalFormat::Parquet, false),
        (ScandalFormat::Parquet, true),
        (ScandalFormat::Vortex, false),
        (ScandalFormat::Vortex, true),
    ] {
        seen.push((fmt, lazy, measure(fmt, lazy).await?));
    }
    let report = seen
        .iter()
        .map(|(fmt, lazy, r)| format!("{fmt:?} lazy={lazy}: {r:?}"))
        .collect::<Vec<_>>()
        .join("\n");
    println!("{report}");
    for (fmt, lazy, reads) in &seen {
        let expected = expected(*fmt, *lazy);
        assert_eq!(
            reads, &expected,
            "{fmt:?} lazy={lazy} read differently:\n{report}"
        );
    }
    Ok(())
}

const fn io(heads: usize, gets: usize, bytes: u64) -> Io {
    Io { heads, gets, bytes }
}

fn expected(fmt: ScandalFormat, lazy: bool) -> Reads {
    // Registration caches the footer tail. Here it covers the Parquet page indexes and
    // Vortex zone maps the query needs. Lazy scans fetch the tail again for each query.
    let (register, query) = match (fmt, lazy) {
        (ScandalFormat::Parquet, false) => (io(0, 1, 65_536), io(0, 1, 81_225)),
        (ScandalFormat::Parquet, true) => (io(0, 0, 0), io(0, 2, 146_761)),
        // The 256 KiB footer tail covers all four Vortex zone maps. Reusing
        // those segments saves a separate 1,852-byte GET on every open.
        (ScandalFormat::Vortex, false) => (io(0, 1, 262_144), io(0, 2, 131_304)),
        (ScandalFormat::Vortex, true) => (io(0, 0, 0), io(0, 3, 393_448)),
        _ => unreachable!("only Parquet and Vortex are measured"),
    };
    Reads {
        register,
        first_query: query,
        second_query: query,
    }
}

/// Sorted probes, which need the `probe` feature.
#[cfg(feature = "probe")]
mod sorted_probe {
    use std::ops::Range;
    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use bytes::Bytes;
    use datafusion::datasource::MemTable;
    use datafusion::physical_plan::{collect, displayable};
    use object_store::path::Path as ObjectPath;
    use object_store::{ObjectStore, ObjectStoreExt};
    use parquet::arrow::ArrowWriter;
    use parquet::file::metadata::ParquetMetaDataReader;
    use parquet::file::properties::{EnabledStatistics, WriterProperties};
    use scandal::plan::SortOrder;
    use scandal_datafusion::{
        ScandalFormat, ScandalObjectEntry, ScandalTableConfig, ScandalTableProvider,
    };
    use vortex_error::{VortexResult, vortex_err};

    use super::{CountingObjectStore, Io, io, make_scandal_ctx};

    /// Row groups of the probed file, each of [`PROBE_PAGES`] pages of [`PROBE_PAGE_ROWS`] rows.
    const PROBE_ROW_GROUPS: usize = 4;
    const PROBE_PAGES: usize = 512;
    const PROBE_PAGE_ROWS: usize = 16;
    /// Looks up a few keys, far apart, so most pages are skipped.
    const PROBE_SQL: &str = "SELECT k FROM t WHERE k IN (SELECT b_key FROM probe_dim)";

    /// A sorted `k` beside `width - 1` payload columns, written with many small pages per row group
    /// so each column's page indexes are large and far apart.
    fn probe_parquet(width: usize) -> VortexResult<Bytes> {
        let rows = (PROBE_ROW_GROUPS * PROBE_PAGES * PROBE_PAGE_ROWS) as i64;
        let fields: Vec<Field> = (0..width)
            .map(|c| {
                let name = if c == 0 {
                    "k".to_owned()
                } else {
                    format!("p{c}")
                };
                Field::new(name, DataType::Int64, false)
            })
            .collect();
        let columns: Vec<arrow_array::ArrayRef> = (1..=width as i64)
            .map(|m| {
                Arc::new(Int64Array::from_iter_values((0..rows).map(|k| k * m)))
                    as arrow_array::ArrayRef
            })
            .collect();
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
            .map_err(|e| vortex_err!("{e}"))?;
        let props = WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_max_row_group_row_count(Some(PROBE_PAGES * PROBE_PAGE_ROWS))
            .set_data_page_row_count_limit(PROBE_PAGE_ROWS)
            .set_write_batch_size(PROBE_PAGE_ROWS)
            .build();
        let mut buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buf, batch.schema(), Some(props))
            .map_err(|e| vortex_err!("{e}"))?;
        writer.write(&batch).map_err(|e| vortex_err!("{e}"))?;
        writer.close().map_err(|e| vortex_err!("{e}"))?;
        Ok(Bytes::from(buf))
    }

    /// Where a Parquet file's page indexes sit: the region that holds them all, their total size,
    /// and the size of the key's (leaf 0's) alone.
    struct PageIndexLayout {
        region: Range<u64>,
        total: u64,
        key: u64,
    }

    impl PageIndexLayout {
        fn of(bytes: &Bytes) -> VortexResult<Self> {
            let metadata = ParquetMetaDataReader::new()
                .parse_and_finish(bytes)
                .map_err(|e| vortex_err!("{e}"))?;
            let ranges = |leaf: Option<usize>| {
                metadata
                    .row_groups()
                    .iter()
                    .flat_map(|rg| rg.columns().iter().enumerate())
                    .filter(move |(idx, _)| leaf.is_none_or(|leaf| *idx == leaf))
                    .flat_map(|(_, chunk)| [chunk.column_index_range(), chunk.offset_index_range()])
                    .flatten()
            };
            let size = |leaf| ranges(leaf).map(|r| r.end - r.start).sum::<u64>();
            let start = ranges(None).map(|r| r.start).min().unwrap_or(0);
            let end = ranges(None).map(|r| r.end).max().unwrap_or(0);
            Ok(Self {
                region: start..end,
                total: size(None),
                key: size(Some(0)),
            })
        }

        /// How much of the page-index region `reads` of a `len`-byte file fetched, besides the
        /// speculative footer tail read every open makes.
        fn read_of(&self, reads: &[Range<u64>], len: u64) -> u64 {
            reads
                .iter()
                .filter(|r| r.end != len)
                .map(|r| {
                    r.end
                        .min(self.region.end)
                        .saturating_sub(r.start.max(self.region.start))
                })
                .sum()
        }
    }

    #[derive(Debug)]
    struct ProbeReads {
        register: Io,
        register_indexes: u64,
        query: Io,
        query_indexes: u64,
    }

    async fn measure_probe(
        width: usize,
        cache: bool,
    ) -> VortexResult<(ProbeReads, PageIndexLayout)> {
        let bytes = probe_parquet(width)?;
        let layout = PageIndexLayout::of(&bytes)?;
        let store = Arc::new(CountingObjectStore::new());
        let path = ObjectPath::from("probe.parquet");
        let len = bytes.len() as u64;
        store
            .put(&path, bytes.into())
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        let config = ScandalTableConfig::new()
            .with_sort_order("k", SortOrder::ascending_sql())
            .with_cache_metadata(cache);
        let provider = ScandalTableProvider::try_from_object_store(
            ScandalFormat::Parquet,
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            vec![ScandalObjectEntry::with_size(path, len)],
            config,
        )
        .await
        .map_err(|e| vortex_err!("{e}"))?;
        let register = store.snapshot();
        let ctx = make_scandal_ctx(1);
        ctx.register_table("t", Arc::new(provider))
            .map_err(|e| vortex_err!("{e}"))?;
        let keys = [100_i64, 20_000, 31_000];
        let dim = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "b_key",
                DataType::Int64,
                false,
            )])),
            vec![Arc::new(Int64Array::from(keys.to_vec()))],
        )
        .map_err(|e| vortex_err!("{e}"))?;
        let dim =
            MemTable::try_new(dim.schema(), vec![vec![dim]]).map_err(|e| vortex_err!("{e}"))?;
        ctx.register_table("probe_dim", Arc::new(dim))
            .map_err(|e| vortex_err!("{e}"))?;
        let plan = ctx
            .sql(PROBE_SQL)
            .await
            .map_err(|e| vortex_err!("{e}"))?
            .create_physical_plan()
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        let shown = displayable(plan.as_ref()).indent(true).to_string();
        assert!(
            shown.contains("SortedProbe"),
            "expected a sorted probe:\n{shown}"
        );
        let rows = collect(plan, ctx.task_ctx())
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        assert_eq!(
            rows.iter().map(RecordBatch::num_rows).sum::<usize>(),
            keys.len()
        );
        let reads: Vec<_> = store
            .recorded_ranges
            .lock()
            .iter()
            .map(|(_, range)| range.clone())
            .collect();
        let (opening, execution) = reads.split_at(register.gets);
        let measured = ProbeReads {
            register,
            register_indexes: layout.read_of(opening, len),
            query: store.since(register),
            query_indexes: layout.read_of(execution, len),
        };
        Ok((measured, layout))
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn caching_a_footer_does_not_prefetch_payload_indexes() -> VortexResult<()> {
        let (cached, layout) = measure_probe(30, true).await?;
        let (uncached, _) = measure_probe(30, false).await?;
        println!(
            "cached {cached:?}, uncached {uncached:?}, key {} of {} bytes",
            layout.key, layout.total
        );
        for reads in [cached, uncached] {
            assert_eq!(reads.register, io(0, 1, 65_536));
            assert_eq!(reads.register_indexes, 0);
            assert_eq!(reads.query_indexes, layout.key);
        }
        Ok(())
    }

    /// An uncached sorted probe opens its file with the key's page indexes alone: widening the file
    /// from 2 to 30 columns grows its page indexes fifteenfold, but the probe still reads only the
    /// key's. (It reads the wider footer whole, which grows with the width regardless.)
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn uncached_sorted_probe_reads_only_the_key_page_indexes() -> VortexResult<()> {
        let (narrow, narrow_layout) = measure_probe(2, false).await?;
        let (wide, wide_layout) = measure_probe(30, false).await?;
        let (narrow, narrow_index_read) = (narrow.query, narrow.query_indexes);
        let (wide, wide_index_read) = (wide.query, wide.query_indexes);
        let report = format!(
            "narrow: {narrow:?}, {narrow_index_read} of {} page-index bytes (key's: {}); \
         wide: {wide:?}, {wide_index_read} of {} (key's: {})",
            narrow_layout.total, narrow_layout.key, wide_layout.total, wide_layout.key
        );
        println!("{report}");
        // Shaped so the wide file's page indexes dwarf any footer tail and the key's entries sit
        // further apart than reads coalesce over; otherwise this would show nothing.
        assert!(wide_layout.total > 1 << 20, "{report}");
        assert_eq!(
            wide_index_read, wide_layout.key,
            "the wide probe must read the key's page indexes and no others: {report}"
        );
        // Opening with every page index, as the probe did before, read the region whole: narrow
        // io(0, 4, 512_121) and wide io(0, 5, 2_189_687). Reading the key's entries one by one costs
        // the wide file seven more GETs, all in one concurrent batch (they sit ~300 KiB apart, too
        // sparse to coalesce), for 1.84 MB fewer bytes.
        assert_eq!(
            (narrow, wide),
            (io(0, 4, 440_376), io(0, 12, 351_796)),
            "a change here is a change in I/O: {report}"
        );
        Ok(())
    }
}
