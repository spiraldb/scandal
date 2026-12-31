mod fixture;
mod step1;
mod step2;
mod step3;
mod step4;

use std::sync::Arc;

use scandal::fields::Path;
use scandal::plan::{FieldOrdinal, Plan, Span};
use scandal::scan::{Config, Progress, Query, Scan, Wanted};
use scandal::session::new_scan_session;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::builders::{ArrayBuilder, VarBinViewBuilder};
use vortex_array::dtype::{DType, Nullability::NonNullable, PType, StructFields};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::{BufferAllocatorRef, BufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_expr::{Expression, col, eq, gt_eq, lit};

use vortex_session::VortexSession;

use fixture::Range;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Layout {
    Plain,
    Statistics,
    Dictionary,
    Paged,
}

#[derive(Clone)]
struct File {
    object: u32,
    len: u64,
    session: VortexSession,
}

fn schema() -> DType {
    DType::Struct(
        StructFields::new(
            ["id", "status"].into(),
            vec![
                DType::Primitive(PType::I64, NonNullable),
                DType::Utf8(NonNullable),
            ],
        ),
        NonNullable,
    )
}

impl File {
    fn span(&self, r: Range) -> VortexResult<Span> {
        vortex_ensure!(
            r.off <= self.len && r.len <= self.len - r.off,
            "range past end of file"
        );
        Ok(Span {
            object: self.object,
            offset: r.off,
            len: u32::try_from(r.len)?,
        })
    }
}

fn decode_i64(bytes: &[u8], allocator: BufferAllocatorRef) -> VortexResult<ArrayRef> {
    vortex_ensure!(bytes.len().is_multiple_of(8), "truncated id");
    let mut values = BufferMut::with_capacity_in(bytes.len() / 8, allocator);
    for chunk in bytes.as_chunks::<8>().0 {
        values.push(i64::from_le_bytes(*chunk));
    }
    Ok(PrimitiveArray::new(values.freeze(), Validity::NonNullable).into_array())
}

fn decode_strings(mut bytes: &[u8], allocator: BufferAllocatorRef) -> VortexResult<ArrayRef> {
    let mut out = VarBinViewBuilder::with_capacity_in(DType::Utf8(NonNullable), 0, allocator);
    while !bytes.is_empty() {
        let (len, rest) = bytes
            .split_first_chunk::<4>()
            .ok_or_else(|| vortex_err!("truncated string length"))?;
        let n = u32::from_le_bytes(*len) as usize;
        vortex_ensure!(rest.len() >= n, "truncated string body");
        let s = std::str::from_utf8(&rest[..n]).map_err(|e| vortex_err!("{e}"))?;
        out.append_value(s);
        bytes = &rest[n..];
    }
    Ok(out.finish())
}

pub enum Selection {
    All,
    HighIds,
    Refunded,
}

impl Layout {
    pub fn run(self, selections: &[Selection]) -> VortexResult<()> {
        let data = self.sample()?;
        let session = new_scan_session();
        let tail = Span::trailer(0, data.len() as u64);
        let audited = scandal::audit::file(self.open_file(tail, &session), &data, &session)?;
        assert_eq!(audited.len(), 80_000);
        println!("audit: {} rows ok", audited.len());

        for selection in selections {
            let (label, filter, expected) = match selection {
                Selection::All => ("full scan", None, 80_000),
                Selection::HighIds => (
                    "id >= 65000",
                    Some(gt_eq(col("id"), lit(65_000i64))),
                    15_000,
                ),
                Selection::Refunded => (
                    "status = 'refunded'",
                    Some(eq(col("status"), lit("refunded"))),
                    1,
                ),
            };
            let rows = self.scan(&data, label, filter)?;
            assert_eq!(rows, expected, "{label}");
        }
        Ok(())
    }

    fn scan(self, data: &[u8], label: &str, filter: Option<Expression>) -> VortexResult<usize> {
        let session = new_scan_session();
        let root = Plan::unopened(
            u64::MAX,
            schema(),
            self.open_file(Span::trailer(0, data.len() as u64), &session),
        );
        let query = Query {
            rows: None,
            ordered: true,
            wanted: Wanted::All,
            filter: filter.map(|f| f.bind(&schema())).transpose()?,
            emit: Path::project(
                &schema(),
                vec![FieldOrdinal(0).into(), FieldOrdinal(1).into()],
            )?,
        };

        let scan = Scan::open(Arc::new(root), query, Config::new(session.clone()))?;
        let mut ctx = ExecutionCtx::new(session);
        let mut worker = scan.worker();
        let mut total_rows = 0;
        let mut spans = Vec::new();
        loop {
            match worker.step(|| 0)? {
                Progress::Idle => {
                    while let Some(read) = scan.next_read(0) {
                        let s = read.span();
                        let start = usize::try_from(s.offset)?;
                        let range = start..start + s.len as usize;
                        spans.push(range.clone());
                        read.complete(0, Ok(ByteBuffer::copy_from(&data[range])));
                    }
                }
                Progress::Output(batch) => {
                    let array = batch.array.execute::<StructArray>(&mut ctx)?;
                    total_rows += array.len();
                }
                Progress::Continue => {}
                Progress::Done => break,
            }
        }
        let stats = scan.stats();
        let file_len = data.len();
        println!(
            "{label}: rows={total_rows} reads={} bytes_read={}/{file_len} values_tested={} zones_stats={} zones_dict={} pages_decoded={}",
            stats.reads,
            stats.bytes_read,
            stats.values_tested,
            stats.zones_stats,
            stats.zones_dict,
            stats.pages_decoded,
        );
        if self == Self::Paged {
            println!("  spans: {spans:?}");
        }
        Ok(total_rows)
    }
}
