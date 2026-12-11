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
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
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
    gets: AtomicUsize,
    heads: AtomicUsize,
    recorded_ranges: parking_lot::Mutex<Vec<(String, Range<u64>)>>,
}

impl CountingObjectStore {
    fn new() -> Self {
        Self {
            inner: InMemory::new(),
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
        self.gets.fetch_add(1, Ordering::AcqRel);
        let res = self.inner.get_opts(location, options).await?;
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
        {
            let mut guard = self.recorded_ranges.lock();
            for r in ranges {
                guard.push((location.to_string(), r.clone()));
            }
        }
        self.inner.get_ranges(location, ranges).await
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
    // Cached: registration reads the footer tail and the page indexes or zone maps once; each
    // query then reads only the surviving row group's / zone's column chunks.
    // Lazy: nothing at registration; each query reads the footer again, then its data.
    // Cached Parquet reads its page indexes out of the footer tail it already fetched (they sit
    // just before the footer), so registration is one GET of the 64 KiB tail; it used to fetch
    // them again (2 GETs, 69,956 bytes).
    let (register, query) = match (fmt, lazy) {
        (ScandalFormat::Parquet, false) => (io(1, 1, 65_536), io(0, 1, 81_225)),
        (ScandalFormat::Parquet, true) => (io(0, 0, 0), io(0, 2, 146_761)),
        (ScandalFormat::Vortex, false) => (io(1, 2, 263_996), io(0, 2, 131_304)),
        // A lazy Vortex file opens through `VortexFormat::open` like a cached one: the 256 KiB
        // footer tail, then the zone maps of all four columns in one batched 1,852-byte read,
        // then the surviving zone's data. It used to read the tail, then `k`'s 460-byte zone map
        // twice and `a`'s once (3 GETs, 1,380 bytes), so 6 GETs and 394,828 bytes: now two
        // round trips fewer for 472 bytes more (the maps of `b` and `c`, less `k`'s second
        // read). Every map is read at open because a `FileMetadata`'s zone answers must not
        // depend on what a plan fetched.
        (ScandalFormat::Vortex, true) => (io(0, 0, 0), io(0, 4, 395_300)),
        _ => unreachable!("only Parquet and Vortex are measured"),
    };
    Reads {
        register,
        first_query: query,
        second_query: query,
    }
}
