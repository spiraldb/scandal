//! Scan a real file whose data chunks, zone maps and requested clip have distinct boundaries.

#![allow(clippy::tests_outside_test_module)]

#[path = "column_zones/opened.rs"]
mod opened;
#[path = "column_zones/qualify.rs"]
mod qualify;

use std::num::NonZeroUsize;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};

use crate::stats::FileZoneMaps;
use crate::{VortexLazyTableFile, VortexLowerCx, VortexSharedState, builtin_lowerer_registry};
use bytes::Bytes;
use scandal::format::ZoneInputs;
use scandal::host::{HostIoDriver, MemoryObjectDriver};
use scandal::io::{ByteRead, IoLimits, IoScheduler, ObjectId, ObjectSpec};
use scandal::operator::scan::{Scan, ScanOrder, ScanRequest, ScanWorkerProgress};
use scandal::plan::{
    AggRequest, AggregateFnVTableExt, ColumnSelection, CompareOperator, Emit, FieldOrdinal,
    IoContext, LazyNode, NumericalAggregateOpts, Plan, RowRestriction, RowSet, and, col, dynamic,
    gt_eq, lit, lt,
};
use vortex_array::aggregate_fn::fns::{max::Max, min::Min};
use vortex_array::aggregate_fn::session::AggregateFnSession;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::dtype::session::DTypeSession;
use vortex_array::dtype::{DType, FieldNames, FieldPath, Nullability, PType};
use vortex_array::memory::MemorySession;
use vortex_array::optimizer::kernels::KernelSession;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::session::ScalarFnSession;
use vortex_array::session::ArraySession;
use vortex_array::validity::Validity;
use vortex_array::{IntoArray, VortexSessionExecute};
use vortex_buffer::{ByteBuffer, ByteBufferMut};
use vortex_error::{VortexResult, vortex_err};
use vortex_expr::stats::StatsSession;
use vortex_file::{
    Footer, OpenOptionsSessionExt, VortexFile, WriteOptionsSessionExt, WriteStrategyBuilder,
    register_default_encodings,
};
use vortex_io::runtime::Handle;
use vortex_io::runtime::single::block_on;
use vortex_io::session::{RuntimeSession, RuntimeSessionExt};
use vortex_layout::LayoutStrategy;
use vortex_layout::layouts::chunked::writer::ChunkedLayoutStrategy;
use vortex_layout::layouts::collect::CollectStrategy;
use vortex_layout::layouts::flat::writer::FlatLayoutStrategy;
use vortex_layout::layouts::repartition::{RepartitionStrategy, RepartitionWriterOptions};
use vortex_layout::layouts::zoned::Zoned;
use vortex_layout::layouts::zoned::writer::{ZonedLayoutOptions, ZonedStrategy};
use vortex_layout::session::LayoutSession;
use vortex_scan::selection::Selection;
use vortex_session::VortexSession;

const BLOCK: usize = 4096;
const ROWS: usize = 20 * BLOCK + 391;
const CLIP: Range<u64> = 5017..(ROWS as u64 - 97);

fn writer(zone: usize, chunk: usize) -> VortexResult<Arc<dyn LayoutStrategy>> {
    Ok(Arc::new(ZonedStrategy::new(
        RepartitionStrategy::new(
            ChunkedLayoutStrategy::new(FlatLayoutStrategy::default()),
            RepartitionWriterOptions {
                block_size_minimum: 0,
                block_len_multiple: chunk,
                block_size_target: None,
                canonicalize: true,
            },
        ),
        CollectStrategy::new(FlatLayoutStrategy::default()),
        ZonedLayoutOptions {
            block_size: NonZeroUsize::new(zone).ok_or_else(|| vortex_err!("empty zone"))?,
            aggregate_fns: Some(Arc::from([
                Min.bind(NumericalAggregateOpts::default()),
                Max.bind(NumericalAggregateOpts::default()),
            ])),
            concurrency: NonZeroUsize::MIN,
        },
    )))
}

fn b(i: i64) -> i64 {
    71_003 - i + i % 17 * 100
}

#[derive(Default)]
struct Reads {
    metadata: Vec<Range<u64>>,
    payload: Vec<Range<u64>>,
    requests: Vec<Range<u64>>,
}

impl Reads {
    fn from_footer(footer: &Footer, zones: [usize; 2]) -> VortexResult<Self> {
        let mut reads = Self::default();
        let range = |id: u32| {
            let spec = &footer.segment_map()[id as usize];
            spec.offset..spec.offset + u64::from(spec.length)
        };
        let columns = footer.layout().children()?;
        assert_eq!(columns.len(), 2);
        for (column, (zone, chunk)) in columns.iter().zip([(zones[0], 3), (zones[1], 5)]) {
            let zoned = column
                .as_opt::<Zoned>()
                .ok_or_else(|| vortex_err!("missing zones"))?;
            assert_eq!(zoned.zone_maps()[0].zone_len(), zone * BLOCK);
            let children = column.children()?;
            let chunks = children[0].children()?;
            assert_eq!(chunks.len(), ROWS.div_ceil(chunk * BLOCK));
            for (i, child) in chunks.iter().enumerate() {
                let len = (ROWS - i * chunk * BLOCK).min(chunk * BLOCK);
                assert_eq!(child.row_count(), len as u64);
                reads.payload.push(range(*child.segment_ids()[0]));
            }
            assert_eq!(children[1].row_count(), ROWS.div_ceil(zone * BLOCK) as u64);
            reads.metadata.push(range(*children[1].segment_ids()[0]));
        }
        Ok(reads)
    }

    // A single coalesced read can touch multiple segments, including gaps
    // that the worker never decodes. Count physical overlaps after footer open.
    fn counts(&self, segments: &[Range<u64>]) -> (usize, usize) {
        let mut distinct = 0;
        let mut repeats = 0;
        for seg in segments {
            let hits = self
                .requests
                .iter()
                .filter(|read| read.start < seg.end && seg.start < read.end)
                .count();
            distinct += usize::from(hits > 0);
            repeats += hits.saturating_sub(1);
        }
        (distinct, repeats)
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Case {
    Independent,
    Cross,
    Aggregate,
    Sparse,
    Tighten,
}

impl Case {
    fn request(self, dtype: &DType, limit: &Arc<AtomicI64>) -> VortexResult<ScanRequest> {
        let filter = match self {
            Self::Cross => lt(col("b"), col("a")),
            Self::Sparse => gt_eq(col("a"), lit(0_i64)),
            Self::Tighten => {
                let bound = Arc::clone(limit);
                dynamic(
                    CompareOperator::Lt,
                    move || Scalar::from(bound.load(Ordering::Relaxed)).into_value(),
                    DType::Primitive(PType::I64, Nullability::NonNullable),
                    true,
                    col("a"),
                )
            }
            _ => and(
                gt_eq(col("a"), lit(21_017_i64)),
                gt_eq(col("b"), lit(9_001_i64)),
            ),
        }
        .bind(dtype)?;
        let emit = if self == Self::Aggregate {
            Emit::scalar_aggregate(vec![
                AggRequest::row_count(),
                AggRequest::top_field(
                    dtype,
                    FieldOrdinal(0),
                    Min.bind(NumericalAggregateOpts::default()),
                )?,
                AggRequest::top_field(
                    dtype,
                    FieldOrdinal(1),
                    Max.bind(NumericalAggregateOpts::default()),
                )?,
            ])
        } else {
            Emit::Project(col("a").bind(dtype)?)
        };
        Ok(ScanRequest::new(Some(filter), emit))
    }
}

fn make_session(handle: Handle) -> VortexSession {
    let session = VortexSession::empty()
        .with::<MemorySession>()
        .with::<DTypeSession>()
        .with::<ArraySession>()
        .with::<LayoutSession>()
        .with::<ScalarFnSession>()
        .with::<AggregateFnSession>()
        .with::<StatsSession>()
        .with::<KernelSession>()
        .with::<RuntimeSession>()
        .with_handle(handle);
    register_default_encodings(&session);
    session
}

async fn write_file(session: &VortexSession, zones: [usize; 2]) -> VortexResult<ByteBuffer> {
    let rows = 0..i64::try_from(ROWS)?;
    let data = StructArray::try_new(
        FieldNames::from(["a", "b"]),
        vec![
            PrimitiveArray::from_iter(rows.clone()).into_array(),
            PrimitiveArray::from_iter(rows.map(b)).into_array(),
        ],
        ROWS,
        Validity::NonNullable,
    )?
    .into_array();
    let strategy = WriteStrategyBuilder::from_session(session)
        .with_row_block_size(BLOCK)
        .with_data_block_target_bytes(None)
        .with_field_writer(
            FieldPath::from_name("a"),
            writer(zones[0] * BLOCK, 3 * BLOCK)?,
        )
        .with_field_writer(
            FieldPath::from_name("b"),
            writer(zones[1] * BLOCK, 5 * BLOCK)?,
        )
        .build();
    let mut buf = ByteBufferMut::empty();
    session
        .write_options()
        .disable_editions()
        .with_strategy(strategy)
        .write(&mut buf, data.to_array_stream())
        .await?;
    Ok(buf.freeze())
}

#[test]
fn misaligned_column_zones() -> VortexResult<()> {
    block_on(|handle| async move {
        let session = make_session(handle);
        let buffer = write_file(&session, [2, 3]).await?;
        let bytes = Bytes::copy_from_slice(buffer.as_slice());
        let file = session.open_options().open_buffer(buffer)?;
        // Only the first and last chunks of b can be eliminated by this
        // selection. Neither the unprojected a nor a zone map is payload.
        let footer = file.footer();
        let reads = Reads::from_footer(footer, [2, 3])?;
        let maps = FileZoneMaps {
            state: None,
            footer,
            preloaded: &Default::default(),
            zone_cache: None,
            object_id: ObjectId(0),
            session: &session,
        };
        let mut preview = Vec::new();
        maps.visit_payload(
            &ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
            &RowSet::from_indices(vec![1, ROWS as u64 - 1])?,
            &mut |target| {
                preview.push(target.read.response_range(None).unwrap());
                false
            },
        );
        let first_b = ROWS.div_ceil(3 * BLOCK);
        assert_eq!(
            preview,
            [
                reads.payload[first_b].clone(),
                reads.payload.last().unwrap().clone()
            ]
        );
        opened::check_opened(&session, &file, &bytes).await?;
        for split in [Split::Unsplit, Split::Natural, Split::Capped] {
            for case in [
                Case::Independent,
                Case::Cross,
                Case::Aggregate,
                Case::Sparse,
                Case::Tighten,
            ] {
                run(&session, &file, &bytes, split, case).await?;
            }
        }
        Ok(())
    })
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Split {
    Unsplit,
    Natural,
    Capped,
    Warm,
    Windowed,
}

async fn run(
    session: &VortexSession,
    file: &VortexFile,
    bytes: &Bytes,
    split: Split,
    case: Case,
) -> VortexResult<()> {
    let footer = file.footer();
    let run = ScanRun::new(
        session,
        footer,
        bytes,
        ObjectSpec::nvme("misaligned", Some(bytes.len() as u64)),
    )?;
    let request = case.request(footer.dtype(), &run.limit)?;
    let object = run.object;
    let plan = if split == Split::Unsplit {
        VortexLowerCx::new(
            builtin_lowerer_registry(),
            Arc::clone(footer.segment_map()),
            session,
            object,
            Arc::new(AtomicU64::new(1)),
        )
        .with_target_morsel_rows(Some(ROWS as u64))
        .with_row_window(Some(CLIP))
        .lower(footer.layout())?
    } else {
        let cap = (split == Split::Capped).then_some(BLOCK as u64);
        let table = VortexLazyTableFile::new(object, footer.dtype().clone(), session.clone())
            .with_cached_footer(footer.clone())
            .with_shared_state(Arc::new(VortexSharedState::new().with_max_morsel_rows(cap)))
            .with_row_filter(Some(CLIP), Selection::All);
        let scope = run.scheduler.scope();
        let mut io = scope.session();
        table
            .expand(
                &request.for_expansion(session),
                &mut IoContext::new(&scope, &mut io),
            )
            .await?
    };
    let windows = window_rows(&plan)?;
    assert_eq!(windows.iter().sum::<u64>(), CLIP.end - CLIP.start);
    assert_eq!(windows.len() == 1, split == Split::Unsplit);
    if split == Split::Capped {
        assert!(windows.iter().all(|&rows| rows <= BLOCK as u64));
    }
    run.check(plan, request, split, case, CLIP, &windows)?;
    Ok(())
}

fn window_rows(plan: &Plan) -> VortexResult<Vec<u64>> {
    Ok(match plan {
        Plan::Concat(parts) => (0..parts.partition_count())
            .map(|i| Ok(parts.partition_span(i)?.row_count()))
            .collect::<VortexResult<Vec<_>>>()?,
        Plan::Struct { row_count, .. } => vec![*row_count],
        Plan::Zoned { data, .. } => return window_rows(data),
        _ => return Err(vortex_err!("expected a struct or its partitions")),
    })
}

struct ScanRun<'a> {
    session: &'a VortexSession,
    scheduler: Arc<IoScheduler>,
    object: ObjectId,
    driver: MemoryObjectDriver,
    reads: Reads,
    limit: Arc<AtomicI64>,
}

impl<'a> ScanRun<'a> {
    fn new(
        session: &'a VortexSession,
        footer: &Footer,
        bytes: &Bytes,
        spec: ObjectSpec,
    ) -> VortexResult<Self> {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let object = scheduler.register(spec);
        let driver = MemoryObjectDriver::new();
        driver.insert(object, bytes.clone());
        Ok(Self {
            session,
            scheduler,
            object,
            driver,
            reads: Reads::from_footer(footer, [2, 3])?,
            limit: Arc::new(AtomicI64::new(100_000)),
        })
    }

    fn check(
        self,
        plan: Arc<Plan>,
        request: ScanRequest,
        split: Split,
        case: Case,
        rows: Range<u64>,
        windows: &[u64],
    ) -> VortexResult<Reads> {
        let Self {
            session,
            scheduler,
            driver,
            mut reads,
            limit,
            ..
        } = self;
        let sparse = [5017, 8191, 8192, 12288, 20479, 20480, 61440, CLIP.end - 1];
        let plan = if case == Case::Sparse {
            Arc::new(Plan::selected(
                plan,
                RowRestriction::Include(RowSet::from_indices(
                    sparse.iter().map(|i| i - CLIP.start).collect(),
                )?),
            ))
        } else {
            plan
        };
        let ranked = request.hints.zone_order.is_some();
        let scan = Scan::builder_with_scheduler(
            plan,
            request,
            Arc::clone(&scheduler),
            if ranked {
                ScanOrder::Unordered
            } else {
                ScanOrder::RowOrdered
            },
        )?
        .with_session(session.clone())
        .start();
        let mut ctx = session.create_execution_ctx();
        let mut worker = scan.worker();
        let mut got = Vec::new();
        loop {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    worker.complete(work.execute())?;
                }
                ScanWorkerProgress::Batch(arr) => {
                    got.extend_from_slice(
                        arr.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<i64>(),
                    );
                    // The highest ranked zone crosses two data chunks. Tighten
                    // only after its last matching row has been emitted.
                    if case == Case::Tighten {
                        if ranked && got.last() == Some(&39_999) {
                            limit.store(16_385, Ordering::Relaxed);
                        } else if !ranked && got.len() as u64 == windows[0] {
                            limit.store(33_001, Ordering::Relaxed);
                        }
                    }
                }
                ScanWorkerProgress::Done => break,
                ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            }
            let mut pending = Vec::new();
            scheduler.take_reads(32, &mut pending);
            for read in pending {
                let ByteRead::Range {
                    byte_offset,
                    len_bytes,
                    ..
                } = read.read
                else {
                    return Err(vortex_err!("expected segment range"));
                };
                reads
                    .requests
                    .push(byte_offset..byte_offset + u64::from(len_bytes));
                let id = read.id;
                if let Some(result) = driver.execute_read_sync(&read) {
                    scheduler.complete(id, result);
                }
            }
        }
        if ranked {
            assert_eq!(got.first(), Some(&32_768));
            got.sort_unstable();
        }
        let expected = rows
            .clone()
            .filter(|&row| {
                let i = row as i64;
                match case {
                    Case::Cross => b(i) < i,
                    Case::Sparse => sparse.contains(&row),
                    Case::Tighten if ranked => !(16_385..32_768).contains(&i),
                    Case::Tighten => row < rows.start + windows[0] || i < 33_001,
                    _ => i >= 21_017 && b(i) >= 9_001,
                }
            })
            .map(|i| i as i64)
            .collect::<Vec<_>>();
        let transferred: u64 = reads.requests.iter().map(|r| r.end - r.start).sum();
        eprintln!(
            "{split:?} {case:?} {windows:?} reads={} bytes={transferred} distinct/repeated metadata={:?} payload={:?}",
            reads.requests.len(),
            reads.counts(&reads.metadata),
            reads.counts(&reads.payload),
        );
        if case == Case::Aggregate {
            assert_eq!(
                worker.finish_aggregates()?.as_slice(),
                &[
                    Scalar::from(expected.len() as u64),
                    Scalar::from(expected.first().copied()),
                    Scalar::from(expected.iter().copied().map(b).max()),
                ]
            );
        } else {
            assert_eq!(got.len(), expected.len());
            for (actual, wanted) in got.iter().zip(&expected) {
                assert_eq!(actual, wanted, "{case:?} {split:?}");
            }
        }
        Ok(reads)
    }
}
