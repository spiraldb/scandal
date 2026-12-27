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

use scandal::plan::{AggRequest, Emit, FieldOrdinal};
use scandal_next::fields::Path;
use scandal_next::scan::{LinkEstimate, Progress, Query, Scan, Wanted};
use scandal_next_format::File;
use scandal_next_tablet::{MAGIC, plan, schema};
use vortex_array::ExecutionCtx;
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;
use vortex_expr::Expression;

#[derive(Clone, Debug, PartialEq)]
pub struct Row {
    pub id: i64,
    pub city: Option<String>,
    pub price: f64,
    pub tags: Vec<i32>,
}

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

pub const CITY_PAGE: usize = 100;
pub const PRICE_PAGE: usize = 64;

fn put64(out: &mut Vec<u8>, v: u64) {
    out.extend(v.to_le_bytes());
}

fn bitmap(bits: impl Iterator<Item = bool>) -> Vec<u8> {
    let mut out = vec![];
    for (i, b) in bits.enumerate() {
        if i % 8 == 0 {
            out.push(0);
        }
        *out.last_mut().unwrap() |= (b as u8) << (i % 8);
    }
    out
}

/// `groups[i]` holds the rows of group i; `deletes[i]` flags deleted rows. Empty groups are skipped.
pub fn write(groups: &[Vec<Row>], deletes: &[Option<Vec<bool>>]) -> Vec<u8> {
    let mut out = vec![];
    let mut footer = vec![];
    let live: Vec<_> = groups
        .iter()
        .enumerate()
        .filter(|(_, g)| !g.is_empty())
        .collect();
    footer.extend((live.len() as u32).to_le_bytes());
    for (gi, rows) in live {
        let put = |out: &mut Vec<u8>, bytes: &[u8]| -> (u64, u64) {
            let off = out.len() as u64;
            out.extend(bytes);
            (off, bytes.len() as u64)
        };
        let id: Vec<u8> = rows.iter().flat_map(|r| r.id.to_le_bytes()).collect();
        let id_r = put(&mut out, &id);
        // dictionary, never empty
        let mut dict: Vec<String> = rows.iter().filter_map(|r| r.city.clone()).collect();
        dict.sort();
        dict.dedup();
        if dict.is_empty() {
            dict.push(String::new());
        }
        let mut d = (dict.len() as u32).to_le_bytes().to_vec();
        for s in &dict {
            d.extend((s.len() as u32).to_le_bytes());
            d.extend(s.as_bytes());
        }
        let dict_r = put(&mut out, &d);
        let codes: Vec<u16> = rows
            .iter()
            .map(|r| {
                r.city
                    .as_ref()
                    .map_or(0, |c| dict.binary_search(c).unwrap() as u16)
            })
            .collect();
        let (mut cbytes, mut cix) = (vec![], vec![]);
        for page in codes.chunks(CITY_PAGE).scan(0u64, |n, p| {
            *n += p.len() as u64;
            Some((*n, p))
        }) {
            cbytes.extend(page.1.iter().flat_map(|c| c.to_le_bytes()));
            put64(&mut cix, page.0);
            put64(&mut cix, cbytes.len() as u64);
        }
        let codes_r = put(&mut out, &cbytes);
        let cix_r = put(&mut out, &cix);
        let present_r = put(&mut out, &bitmap(rows.iter().map(|r| r.city.is_some())));
        let (mut pbytes, mut pix, mut n) = (vec![], vec![], 0u64);
        for page in rows.chunks(PRICE_PAGE) {
            n += page.len() as u64;
            let same = page.iter().all(|r| r.price == page[0].price);
            if same {
                pbytes.push(1);
                pbytes.extend((page.len() as u32).to_le_bytes());
                pbytes.extend(page[0].price.to_le_bytes());
            } else {
                pbytes.push(0);
                pbytes.extend(page.iter().flat_map(|r| r.price.to_le_bytes()));
            }
            put64(&mut pix, n);
            put64(&mut pix, pbytes.len() as u64);
        }
        let price_r = put(&mut out, &pbytes);
        let pix_r = put(&mut out, &pix);
        let mut offsets = vec![0u32];
        for r in rows {
            offsets.push(offsets.last().unwrap() + r.tags.len() as u32);
        }
        let off_r = put(
            &mut out,
            &offsets
                .iter()
                .flat_map(|o| o.to_le_bytes())
                .collect::<Vec<_>>(),
        );
        let elems: Vec<u8> = rows
            .iter()
            .flat_map(|r| r.tags.iter().flat_map(|t| t.to_le_bytes()))
            .collect();
        let el_r = put(&mut out, &elems);
        let del_r = match deletes.get(gi).and_then(|d| d.as_ref()) {
            Some(d) => put(&mut out, &bitmap(d.iter().copied())),
            None => (out.len() as u64, 0),
        };
        put64(&mut footer, rows.len() as u64);
        {
            let (a, b) = id_r;
            put64(&mut footer, a);
            put64(&mut footer, b);
        }
        put64(&mut footer, rows.iter().map(|r| r.id).min().unwrap() as u64);
        put64(&mut footer, rows.iter().map(|r| r.id).max().unwrap() as u64);
        {
            let (a, b) = dict_r;
            put64(&mut footer, a);
            put64(&mut footer, b);
        }
        put64(&mut footer, dict.len() as u64);
        for (a, b) in [codes_r, cix_r, present_r, price_r, pix_r, off_r, el_r] {
            put64(&mut footer, a);
            put64(&mut footer, b);
        }
        put64(&mut footer, rows.iter().map(|r| r.tags.len() as u64).sum());
        put64(&mut footer, del_r.0);
        put64(&mut footer, del_r.1);
    }
    let len = footer.len() as u32;
    out.extend(footer);
    out.extend(len.to_le_bytes());
    out.extend(MAGIC.to_le_bytes());
    out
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
    let file = File {
        object: 0,
        len: data.len() as u64,
    };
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
    let session = scandal::session::new_scan_session();
    let mut config = File::config(session.clone(), &[(file, b"tablet", b"v1")])?;
    config.link = link;
    let scan = Scan::open(Arc::new(plan(file)?), query, config)?;
    let mut ctx = ExecutionCtx::new(session);
    if std::env::var_os("TABLET_TRACE").is_some() {
        println!("-- query");
    }
    let mut spans = vec![];
    let mut count = 0;
    let (mut rows, mut reads, mut bytes) = (vec![], 0, 0);
    let mut worker = scan.worker();
    loop {
        match worker.step(|| 0, 0)? {
            Progress::Idle => {
                while let Some(read) = scan.next_read(0) {
                    let s = read.span();
                    let span = s.offset as usize..s.offset as usize + s.len as usize;
                    if std::env::var_os("TABLET_TRACE").is_some() {
                        println!("  read {span:?} ({})", span.len());
                    }
                    reads += 1;
                    bytes += span.len() as u64;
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
            Progress::Reads(_) => unreachable!("step asked for no reads"),
            Progress::Done => break,
        }
    }
    Ok(Outcome {
        rows,
        count,
        reads,
        bytes,
        spans,
    })
}
