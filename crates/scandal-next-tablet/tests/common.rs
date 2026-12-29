#![cfg_attr(
    test,
    allow(
        clippy::cast_possible_truncation,
        clippy::unwrap_used,
        reason = "Test fixtures use bounded inputs and fail on unexpected results."
    )
)]
//! A tablet writer and a serial in-memory host that counts reads.

use std::sync::Arc;

use scandal_next::fields::Path;
use scandal_next::plan::{AggRequest, Emit, FieldOrdinal};
use scandal_next::scan::Config;
use scandal_next::scan::{LinkEstimate, Progress, Query, Scan, Wanted};
use scandal_next_tablet::{plan, schema};
use vortex_array::ExecutionCtx;
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;
use vortex_expr::Expression;

#[path = "fixture/mod.rs"]
mod fixture;
pub use fixture::*;

#[derive(Clone, Debug, PartialEq)]
pub enum Cell {
    I(i64),
    S(Option<String>),
    F(f64),
    L(Vec<i32>),
}

impl Row {
    pub fn cells(&self, fields: &[usize]) -> Vec<Cell> {
        fields
            .iter()
            .map(|f| match f {
                0 => Cell::I(self.id),
                1 => Cell::S(self.city.clone()),
                2 => Cell::F(self.price),
                _ => Cell::L(self.tags.clone()),
            })
            .collect()
    }
}

pub struct Outcome {
    pub rows: Vec<Vec<Cell>>,
    count: u64,
    pub reads: usize,
    pub bytes: u64,
    pub spans: Vec<std::ops::Range<usize>>,
}

pub fn run(data: &[u8], filter: Option<Expression>, fields: &[usize]) -> VortexResult<Outcome> {
    run_on(data, filter, fields, LinkEstimate::LOCAL_DISK)
}

pub fn run_on(
    data: &[u8],
    filter: Option<Expression>,
    fields: &[usize],
    link: LinkEstimate,
) -> VortexResult<Outcome> {
    scan(data, filter, Some(fields), link)
}

pub fn count(data: &[u8]) -> VortexResult<(u64, u64)> {
    let out = scan(data, None, None, LinkEstimate::LOCAL_DISK)?;
    Ok((out.count, out.bytes))
}

fn scan(
    data: &[u8],
    filter: Option<Expression>,
    fields: Option<&[usize]>,
    link: LinkEstimate,
) -> VortexResult<Outcome> {
    let schema = schema();
    let query = Query {
        rows: None,
        ordered: true,
        wanted: Wanted::All,
        filter: filter.map(|f| f.bind(&schema)).transpose()?,
        emit: match fields {
            Some(fields) => Path::project(
                &schema,
                fields
                    .iter()
                    .map(|f| FieldOrdinal(*f as _).into())
                    .collect(),
            )?,
            None => Emit::scalar_aggregate(vec![AggRequest::row_count()]),
        },
    };
    let session = scandal_next::session::new_scan_session();
    let mut config = Config::new(session.clone());
    config.link = link;
    let scan = Scan::open(Arc::new(plan(0, data.len() as u64)?), query, config)?;
    let mut ctx = ExecutionCtx::new(session);
    if std::env::var_os("TABLET_TRACE").is_some() {
        println!("-- query");
    }
    let mut spans = vec![];
    let mut count = 0;
    let mut rows = vec![];
    let mut worker = scan.worker();
    loop {
        match worker.step(|| 0)? {
            Progress::Idle => {
                while let Some(read) = scan.next_read(0) {
                    let s = read.span();
                    let span = s.offset as usize..s.offset as usize + s.len as usize;
                    if std::env::var_os("TABLET_TRACE").is_some() {
                        println!("  read {span:?} ({})", span.len());
                    }
                    read.complete(0, Ok(ByteBuffer::copy_from(&data[span.clone()])));
                    spans.push(span);
                }
            }
            Progress::Output(batch) => {
                let array = batch.array.execute::<StructArray>(&mut ctx)?;
                for r in 0..array.len() {
                    let Some(fields) = fields else {
                        let n = array
                            .unmasked_field(0)
                            .execute_scalar(r, &mut ctx)?
                            .as_primitive()
                            .as_::<u64>()
                            .unwrap();
                        count += n;
                        continue;
                    };
                    let mut row = vec![];
                    for (k, f) in fields.iter().enumerate() {
                        let s = array.unmasked_field(k).execute_scalar(r, &mut ctx)?;
                        row.push(match f {
                            0 => Cell::I(s.as_primitive().as_::<i64>().unwrap()),
                            1 => Cell::S(s.as_utf8().value().map(|v| v.to_string())),
                            2 => Cell::F(s.as_primitive().as_::<f64>().unwrap()),
                            _ => Cell::L(
                                s.as_list()
                                    .elements()
                                    .unwrap()
                                    .iter()
                                    .map(|e| e.as_primitive().as_::<i32>().unwrap())
                                    .collect(),
                            ),
                        });
                    }
                    rows.push(row);
                }
            }
            Progress::Continue => {}
            Progress::Done => break,
        }
    }
    let stats = scan.stats();
    Ok(Outcome {
        rows,
        count,
        reads: stats.reads as usize,
        bytes: stats.bytes_read,
        spans,
    })
}
