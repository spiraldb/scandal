//! The input and scalar oracle use file ordinals. The expected cuts and
//! winning order are checked independently of the planner's cost estimates.

use std::ops::Range;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use arrow_array::{ArrayRef, RecordBatch, UInt64Array};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::schema::types::ColumnPath;
use scandal::format::ScanHints;
use scandal::io::{IoLimits, IoScheduler, ObjectSpec};
use scandal::operator::scan::ScanRequest;
use scandal::plan::{Emit, IoContext, LazyNode, NumericOperator, bound, col, numeric, pack};
use scandal_parquet::{ParquetFile, ParquetIoPump, ParquetSession};
use vortex_array::dtype::Nullability;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::{Case, First};

const COLUMNS: [(&str, usize); 4] = [("a", 4), ("b", 6), ("row", 12), ("rate", 8)];

pub(super) struct Fixture {
    pub case: Case,
    pub scale: usize,
    pub indexed: bool,
    pub bytes: Bytes,
    pub expected: Vec<Vec<u64>>,
}

impl Fixture {
    pub fn write(case: Case, scale: usize, indexed: bool) -> VortexResult<Self> {
        let rows = 0..u64::try_from(24 * scale)?;
        let unit = u64::try_from(scale)?;
        let a = |r| {
            let keep = match case {
                Case::BFirst => (4..10).contains(&(r / unit)),
                Case::AFirst => (6..12).contains(&(r / unit)),
                Case::Positive => true,
            };
            if keep { r + 1 } else { 0 }
        };
        let b = |r| {
            let keep = match case {
                Case::BFirst => !(8..12).contains(&(r / unit)),
                Case::AFirst => r / unit >= 2,
                Case::Positive => true,
            };
            if keep { r + 3 } else { 0 }
        };
        let rate = |r| 17 * r + 5;
        let column = |values: UInt64Array| Arc::new(values) as ArrayRef;
        let batch = RecordBatch::try_from_iter([
            (
                "a",
                column(UInt64Array::from_iter_values(rows.clone().map(a))),
            ),
            (
                "b",
                column(UInt64Array::from_iter_values(rows.clone().map(b))),
            ),
            ("row", column(UInt64Array::from_iter_values(rows.clone()))),
            (
                "rate",
                column(UInt64Array::from_iter_values(rows.clone().map(rate))),
            ),
        ])
        .map_err(|e| vortex_err!("{e}"))?;
        let mut props = WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_write_batch_size(scale)
            .set_statistics_enabled(EnabledStatistics::Page);
        for (name, width) in COLUMNS {
            props =
                props.set_column_data_page_row_count_limit(ColumnPath::from(name), width * scale);
        }
        if !indexed {
            // Preserve offset indexes for identical sparse range planning.
            // The filter columns have neither footer nor page statistics.
            for name in ["a", "b"] {
                props = props
                    .set_column_statistics_enabled(ColumnPath::from(name), EnabledStatistics::None);
            }
        }
        let mut data = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut data, batch.schema(), Some(props.build()))
            .map_err(|e| vortex_err!("{e}"))?;
        writer.write(&batch).map_err(|e| vortex_err!("{e}"))?;
        writer.close().map_err(|e| vortex_err!("{e}"))?;

        let kept: Vec<_> = rows.filter(|&r| a(r) > 0 && b(r) > 0).collect();
        let known = match case {
            Case::BFirst => 4 * unit..8 * unit,
            Case::AFirst => 6 * unit..12 * unit,
            Case::Positive => 0..24 * unit,
        };
        assert!(kept.iter().copied().eq(known));
        let totals = kept.iter().map(|&r| r * rate(r)).collect();
        let shared = kept.iter().copied().map(a).collect();
        Ok(Self {
            case,
            scale,
            indexed,
            bytes: Bytes::from(data),
            expected: vec![kept, totals, shared],
        })
    }

    pub fn open(&self, spec: &ObjectSpec) -> VortexResult<ParquetFile> {
        let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let scope = io.scope();
        let mut session = scope.session();
        let mut cx = IoContext::new(&scope, &mut session);
        let mut open = std::pin::pin!(ParquetFile::open_with_page_indexes(
            spec,
            ParquetSession::new(),
            &mut cx
        ));
        let mut context = Context::from_waker(Waker::noop());
        for _ in 0..64 {
            if let Poll::Ready(file) = open.as_mut().poll(&mut context) {
                return file;
            }
            ParquetIoPump::pump_in_memory(&io, &self.bytes);
        }
        vortex_bail!("fixture metadata open stalled")
    }

    pub fn pages(&self, file: &ParquetFile) -> VortexResult<[Vec<Range<u64>>; 4]> {
        let meta = file.metadata();
        assert_eq!(meta.num_row_groups(), 1);
        let indexes = meta
            .page_index()
            .ok_or_else(|| vortex_err!("missing indexes"))?;
        let mut pages: [Vec<_>; 4] = Default::default();
        for (i, (name, width)) in COLUMNS.into_iter().enumerate() {
            let offsets = indexes
                .offset_index(0, i)
                .ok_or_else(|| vortex_err!("missing offsets for {name}"))?;
            let locations = offsets.page_locations();
            assert_eq!(locations.len(), 24 / width);
            if i < 2 {
                assert_eq!(indexes.column_index(0, i).is_some(), self.indexed);
                assert_eq!(
                    meta.row_group(0).column(i).statistics().is_some(),
                    self.indexed
                );
            }
            for (p, page) in locations.iter().enumerate() {
                assert_eq!(
                    usize::try_from(page.first_row_index)?,
                    p * width * self.scale
                );
                let start = u64::try_from(page.offset)?;
                pages[i].push(start..start + u64::try_from(page.compressed_page_size)?);
            }
        }
        Ok(pages)
    }

    pub fn request(
        &self,
        file: &ParquetFile,
        first: First,
        shared: bool,
    ) -> VortexResult<ScanRequest> {
        let positive = |name| bound::gt(bound::col(name, file.dtype().clone()), bound::lit(0_u64));
        let filter = match (self.case, first) {
            (Case::Positive, _) => positive("a"),
            (_, First::A) => bound::and(positive("a"), positive("b")),
            (_, First::B) => bound::and(positive("b"), positive("a")),
        };
        let total = numeric(NumericOperator::Mul, col("row"), col("rate"));
        let mut fields = vec![("row", col("row")), ("total", total)];
        if shared {
            fields.push(("a", col("a")));
        }
        let projection = pack(fields, Nullability::NonNullable).bind(file.dtype())?;
        Ok(
            ScanRequest::new(Some(filter), Emit::Project(projection)).with_hints(ScanHints {
                target_morsel_rows: Some(0),
                ..ScanHints::default()
            }),
        )
    }
}
