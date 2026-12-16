//! Single-group Parquet domains with A1's independent 4/6 and 12/8 cuts.

use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use arrow_array::{ArrayRef, RecordBatch, UInt64Array};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::schema::types::ColumnPath;
use scandal::format::ScanHints;
use scandal::io::{IoLimits, IoScheduler, ObjectIdentity, ObjectSpec};
use scandal::kernel::ObjectLatencyProfile;
use scandal::operator::scan::ScanRequest;
use scandal::plan::{Emit, IoContext, LazyNode, NumericOperator, bound, col, numeric, pack};
use scandal_parquet::{ParquetFile, ParquetIoPump, ParquetSession};
use vortex_array::dtype::Nullability;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::COLUMNS;

pub(super) const UNIT: usize = 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Stream {
    Shift,
    Shared,
    Correlated,
    Clustered,
    Scattered,
    Four,
    Overlap,
}

impl Stream {
    pub const ALL: [Self; 7] = [
        Self::Shift,
        Self::Shared,
        Self::Correlated,
        Self::Clustered,
        Self::Scattered,
        Self::Four,
        Self::Overlap,
    ];

    pub fn width(self) -> usize {
        match self {
            Self::Shift | Self::Shared | Self::Correlated | Self::Overlap => 2,
            Self::Clustered | Self::Scattered => 3,
            Self::Four => 4,
        }
    }

    pub fn input_count(self) -> usize {
        if self == Self::Overlap {
            1
        } else {
            self.width()
        }
    }

    pub fn project_a(self) -> bool {
        matches!(self, Self::Shared | Self::Four)
    }
}

#[derive(Clone, Copy)]
pub(super) struct Domain {
    pub stream: Stream,
    pub mirror: bool,
}

impl Domain {
    pub fn sequence(stream: Stream) -> impl Iterator<Item = Self> {
        let run = if stream == Stream::Shift { 4 } else { 1 };
        (0..2 * run).map(move |i| Self {
            stream,
            mirror: i >= run,
        })
    }
}

pub(super) struct Fixture {
    stream: Stream,
    pub file: ParquetFile,
    pub spec: ObjectSpec,
    pub bytes: Bytes,
    pub answer: Vec<Vec<u64>>,
}

impl Fixture {
    pub fn write(domain: Domain, rep: usize, delay: Duration) -> VortexResult<Self> {
        let Domain { stream, mirror } = domain;
        let unit = u64::try_from(UNIT)?;
        let rows = 0..24 * unit;
        // Vary the exact matches inside ambiguous pages across repetitions.
        // Positive and negative page proofs stay the same.
        let salt = u64::try_from(rep)? * 79;
        let trim = (salt * 7 % (unit / 2)) * 2;
        let values = |row: u64| {
            let block = row / unit;
            let offset = (row + salt) % unit;
            if stream == Stream::Overlap {
                let (frequent, rare) = if mirror { (7, 0) } else { (0, 7) };
                let a = match offset % 8 {
                    0..=3 => frequent,
                    4 => rare,
                    _ => row + 8,
                };
                return [a, 0, 0, 0];
            }
            let correlated = stream == Stream::Correlated;
            let a = if mirror {
                (6 * unit + trim..12 * unit).contains(&row) || (correlated && block == 5)
            } else {
                (4..10).contains(&block)
            };
            let b = if mirror {
                block >= 2 && !(correlated && block == 5 && offset < unit / 2)
            } else {
                !(8 * unit - trim..12 * unit).contains(&row) || (correlated && block == 8)
            };
            let c = match stream {
                Stream::Clustered => offset < unit / 2,
                _ => offset.is_multiple_of(2),
            };
            let d = !offset.is_multiple_of(4);
            [
                if a { row + 1 + salt } else { 0 },
                if b { row + 3 + salt } else { 0 },
                u64::from(c),
                u64::from(d),
            ]
        };
        let rate = |row| 17 * row + 5;
        let mut fields = Vec::<(&str, ArrayRef)>::new();
        for (i, &name) in COLUMNS.iter().take(stream.input_count()).enumerate() {
            fields.push((
                name,
                Arc::new(UInt64Array::from_iter_values(
                    rows.clone().map(|r| values(r)[i]),
                )),
            ));
        }
        fields.push(("row", Arc::new(UInt64Array::from_iter_values(rows.clone()))));
        fields.push((
            "rate",
            Arc::new(UInt64Array::from_iter_values(rows.clone().map(rate))),
        ));
        let batch = RecordBatch::try_from_iter(fields).map_err(|e| vortex_err!("{e}"))?;
        let mut props = WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_write_batch_size(UNIT)
            .set_statistics_enabled(EnabledStatistics::Page);
        for (name, width) in [
            ("a", 4),
            ("b", 6),
            ("c", 8),
            ("d", 4),
            ("row", 12),
            ("rate", 8),
        ] {
            props =
                props.set_column_data_page_row_count_limit(ColumnPath::from(name), width * UNIT);
        }
        if stream.width() >= 3 {
            props = props.set_column_dictionary_enabled(ColumnPath::from("c"), true);
        }
        let mut data = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut data, batch.schema(), Some(props.build()))
            .map_err(|e| vortex_err!("{e}"))?;
        writer.write(&batch).map_err(|e| vortex_err!("{e}"))?;
        writer.close().map_err(|e| vortex_err!("{e}"))?;

        let kept: Vec<_> = rows
            .filter(|&r| {
                let row = values(r);
                if stream == Stream::Overlap {
                    row[0] > 0 && row[0] != 7
                } else {
                    row[..stream.width()].iter().all(|&v| v > 0)
                }
            })
            .collect();
        assert!(!kept.is_empty());
        let totals = kept.iter().map(|&r| r * rate(r)).collect();
        let shared = kept.iter().map(|&r| values(r)[0]).collect();
        let mut answer = vec![kept, totals];
        if stream.project_a() {
            answer.push(shared);
        }
        let bytes = Bytes::from(data);
        let spec = ObjectSpec::new(
            ObjectIdentity::unique("order.parquet"),
            16,
            None,
            Some(u64::try_from(bytes.len())?),
        )
        .with_latency_profile(ObjectLatencyProfile {
            rtt_ns: u64::try_from(delay.as_nanos())?,
            ..ObjectLatencyProfile::object_store()
        });
        let file = Self::open(&spec, &bytes)?;
        Ok(Self {
            stream,
            file,
            spec,
            bytes,
            answer,
        })
    }

    pub fn open(spec: &ObjectSpec, bytes: &Bytes) -> VortexResult<ParquetFile> {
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
            ParquetIoPump::pump_in_memory(&io, bytes);
        }
        vortex_bail!("metadata open stalled")
    }

    pub fn request(&self, order: &[usize]) -> VortexResult<ScanRequest> {
        let filter = order
            .iter()
            .map(|&i| {
                if self.stream == Stream::Overlap && i == 1 {
                    return bound::not_eq(
                        bound::col("a", self.file.dtype().clone()),
                        bound::lit(7_u64),
                    );
                }
                bound::gt(
                    bound::col(COLUMNS[i], self.file.dtype().clone()),
                    bound::lit(0_u64),
                )
            })
            .reduce(bound::and);
        let total = numeric(NumericOperator::Mul, col("row"), col("rate"));
        let mut fields = vec![("row", col("row")), ("total", total)];
        if self.stream.project_a() {
            fields.push(("a", col("a")));
        }
        let projection = pack(fields, Nullability::NonNullable).bind(self.file.dtype())?;
        Ok(
            ScanRequest::new(filter, Emit::Project(projection)).with_hints(ScanHints {
                target_morsel_rows: Some(0),
                ..ScanHints::default()
            }),
        )
    }
}
