mod dictionary;
mod fixture;
mod pages;
mod reader;
mod statistics;

use std::sync::Arc;

use scandal::fields::Path;
use scandal::plan::{FieldOrdinal, Plan, Span};
use scandal::scan::{Config, Progress, Query, Scan, Stats, Wanted};
use scandal::session::new_scan_session;
use vortex_array::dtype::{DType, Nullability::NonNullable, PType, StructFields};
use vortex_array::{ExecutionCtx, arrays::StructArray};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_ensure};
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

impl Layout {
    fn build_plan(self, file: &File, footer: fixture::Footer) -> VortexResult<Plan> {
        match self {
            Self::Plain => file.plain_plan(footer.groups),
            Self::Statistics => file.statistics_plan(footer),
            Self::Dictionary => file.dictionary_plan(footer),
            Self::Paged => file.paged_plan(footer),
        }
    }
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
            let (rows, _) = self.scan(&data, label, filter)?;
            assert_eq!(rows, expected, "{label}");
        }
        Ok(())
    }

    pub fn plan(self, size: u64, session: &VortexSession) -> Arc<Plan> {
        let footer = self.open_file(Span::trailer(0, size), session);
        Arc::new(Plan::unopened(u64::MAX, schema(), footer))
    }

    pub fn scan(
        self,
        data: &[u8],
        label: &str,
        filter: Option<Expression>,
    ) -> VortexResult<(usize, Stats)> {
        let session = new_scan_session();
        let root = self.plan(data.len() as u64, &session);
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

        let scan = Scan::open(root, query, Config::new(session.clone()))?;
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
        Ok((total_rows, stats))
    }
}
