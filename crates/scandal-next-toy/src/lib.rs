#![cfg_attr(
    test,
    allow(
        clippy::cast_possible_truncation,
        clippy::clone_on_ref_ptr,
        clippy::expect_used,
        clippy::panic,
        clippy::unwrap_used,
        reason = "Test fixtures use bounded inputs and fail on unexpected results."
    )
)]
//! Object 0 holds groups of nullable (id: i64, label: utf8), object 1 deleted u64 positions.
//! The JSON footer ends just before its little-endian u64 length. Each chunk
//! names its data stream, optional preceding dictionary, validity and JSON page index.
//! Offsets are absolute. Data pages have u32 row and payload lengths before
//! complemented bytes. Strings are length prefixed, codes u32, all numbers LE.
//! Intended for trusted toy files.
pub mod format;

use std::sync::Arc;

use scandal_next::condition::{InclusiveUpper, Zone, ZoneTable};
use scandal_next::fields::all_valid;
use scandal_next::plan::{Cell, Children, ColumnPlan, Evidence, Plan, Span, Step};
use serde::{Deserialize, Serialize};
use vortex_array::arrays::{BoolArray, PrimitiveArray, VarBinViewArray};
use vortex_array::dtype::{
    DType,
    Nullability::{NonNullable, Nullable},
    PType, StructFields,
};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

#[derive(Clone, Copy, Serialize, Deserialize)]
struct Block {
    offset: u64,
    len: u32,
    rows: u64,
}

impl Block {
    fn span(self) -> Span {
        Span {
            object: 0,
            offset: self.offset,
            len: self.len,
        }
    }
}

#[derive(Clone, Serialize, Deserialize, PartialOrd, Ord, PartialEq, Eq)]
enum Value {
    Number(i64),
    Text(String),
}

impl Value {
    fn scalar(&self) -> Scalar {
        match self {
            Self::Number(n) => Scalar::from(*n),
            Self::Text(s) => Scalar::from(s.as_str()),
        }
    }
}

#[derive(Serialize, Deserialize)]
struct Stats {
    min: Option<Value>,
    max: Option<Value>,
    cut: bool,
    nulls: u64,
}

impl Stats {
    fn zone(&self) -> Zone {
        let upper = self.max.as_ref().filter(|_| !self.cut).map(Value::scalar);
        Zone {
            min: self.min.as_ref().map(Value::scalar),
            min_exact: self.min.is_some(),
            max_exact: upper.is_some(),
            upper: upper.map(InclusiveUpper),
            null_count: Some(self.nulls),
            ..Zone::default()
        }
    }
}

#[derive(Serialize, Deserialize)]
struct Page {
    data: Block,
    stats: Stats,
}

#[derive(Serialize, Deserialize)]
struct Index {
    // Independent entry domain, excluded from row statistics.
    dictionary: Option<Page>,
    pages: Vec<Page>,
}

#[derive(Serialize, Deserialize)]
struct Chunk {
    stream: Block,
    stats: Stats,
    dictionary: Option<Block>,
    validity: Option<Block>,
    index: Option<Block>,
}

#[derive(Serialize, Deserialize)]
struct Footer {
    groups: Vec<[Chunk; 2]>,
    delete_bytes: Option<u32>,
}

fn schema() -> DType {
    DType::Struct(
        StructFields::new(
            ["id", "label"].into(),
            vec![
                DType::Primitive(PType::I64, Nullable),
                DType::Utf8(Nullable),
            ],
        ),
        NonNullable,
    )
}

fn word(bytes: &[u8]) -> u32 {
    u32::from_le_bytes(
        bytes[..4]
            .try_into()
            .unwrap_or_else(|_| unreachable!("four-byte word")),
    )
}

fn decode(dtype: &DType, encoded: &[u8]) -> VortexResult<ArrayRef> {
    let raw: Vec<_> = encoded.iter().map(|b| !b).collect();
    Ok(match dtype {
        DType::Primitive(PType::I64, _) => PrimitiveArray::from_iter(
            raw.as_chunks::<8>()
                .0
                .iter()
                .copied()
                .map(i64::from_le_bytes),
        )
        .into_array(),
        DType::Primitive(PType::U32, _) => {
            PrimitiveArray::from_iter(raw.as_chunks::<4>().0.iter().map(|b| word(b))).into_array()
        }
        _ => {
            let mut strings = vec![];
            let mut rest = &raw[..];
            while !rest.is_empty() {
                let len = word(rest) as usize;
                strings
                    .push(std::str::from_utf8(&rest[4..4 + len]).map_err(|e| vortex_err!("{e}"))?);
                rest = &rest[4 + len..];
            }
            VarBinViewArray::from_iter_str(strings).into_array()
        }
    })
}

fn indexed(dtype: DType, pages: &[Page]) -> VortexResult<ColumnPlan> {
    let leaves = pages
        .iter()
        .map(|page| {
            let ty = dtype.clone();
            Arc::new(ColumnPlan::array(
                page.data.rows,
                ty.clone(),
                page.data.span(),
                move |b| decode(&ty, b),
            ))
        })
        .collect();
    ColumnPlan::concat(dtype, leaves)
}

fn stream(block: Block, dtype: DType, index: Option<Cell<Index>>) -> VortexResult<ColumnPlan> {
    let ty = dtype.clone();
    let contents = Cell::read(block.span(), move |bytes| {
        let mut leaves = vec![];
        let mut pos = 0;
        while pos < bytes.len() {
            let rows = word(&bytes[pos..]);
            let len = word(&bytes[pos + 4..]) as usize;
            pos += 8;
            let payload = bytes.slice(pos..pos + len);
            let ty = ty.clone();
            leaves.push(Arc::new(ColumnPlan::array(
                rows.into(),
                ty.clone(),
                Vec::<Span>::new(),
                move |_| decode(&ty, &payload),
            )));
            pos += len;
        }
        Ok(Step::Ready(
            Arc::new(ColumnPlan::concat(ty.clone(), leaves)?),
            bytes.len(),
        ))
    });
    let coarse = ColumnPlan::packed(block.rows, dtype.clone(), contents);
    match index {
        Some(index) => coarse.with_refine(Cell::read(index, move |index| {
            Ok(Step::Ready(
                Arc::new(indexed(dtype.clone(), &index.pages)?),
                0,
            ))
        })),
        None => Ok(coarse),
    }
}

fn zones(dtype: DType, pages: &[Page]) -> VortexResult<ZoneTable> {
    let mut end = 0;
    let ends: Vec<_> = pages
        .iter()
        .map(|p| {
            end += p.data.rows;
            end
        })
        .collect();
    let stats: Vec<_> = pages.iter().map(|p| p.stats.zone()).collect();
    ZoneTable::from_zones(
        dtype,
        ends.into(),
        &stats,
        &mut ExecutionCtx::new(VortexSession::empty()),
    )
}

impl Chunk {
    fn column(self, dtype: DType) -> VortexResult<Arc<ColumnPlan>> {
        let rows = self.stream.rows;
        let index = self.index.map(|block| {
            Cell::read(block.span(), |bytes| {
                let index: Index = serde_json::from_slice(bytes).map_err(|e| vortex_err!("{e}"))?;
                Ok(Step::Ready(index, bytes.len()))
            })
        });
        let values = if let Some(dict) = self.dictionary {
            let codes = stream(
                self.stream,
                DType::Primitive(PType::U32, NonNullable),
                index.clone(),
            )?;
            let ty = dtype.clone();
            let entries = ColumnPlan::array(dict.rows, dtype.clone(), dict.span(), move |b| {
                decode(&ty, b)
            });
            ColumnPlan::dict(Arc::new(codes), Arc::new(entries))?
        } else {
            stream(self.stream, dtype.clone(), index.clone())?
        };
        let valid = match self.validity {
            Some(block) => Arc::new(ColumnPlan::array(
                rows,
                DType::Bool(NonNullable),
                block.span(),
                move |b| {
                    Ok(BoolArray::from_iter(
                        (0..usize::try_from(rows)?).map(|i| b[i / 8] & (1 << (i % 8)) != 0),
                    )
                    .into_array())
                },
            )),
            None => all_valid(rows),
        };
        let ty = dtype.as_nullable();
        let table = zones(
            ty.clone(),
            &[Page {
                data: self.stream,
                stats: self.stats,
            }],
        )?;
        let mut column = ColumnPlan::nullable(Arc::new(values), valid)?
            .with_evidence(Evidence::zones(Cell::ready(table)));
        if let Some(index) = index {
            column = column
                .holding(&index)
                .with_evidence(Evidence::zones(Cell::zones(index, move |index| {
                    zones(ty.clone(), &index.pages)
                })));
        }
        Ok(Arc::new(column))
    }
}

fn parse(bytes: &[u8]) -> VortexResult<Plan> {
    let footer: Footer = serde_json::from_slice(bytes).map_err(|e| vortex_err!("{e}"))?;
    let mut groups = vec![];
    for [id, label] in footer.groups {
        let rows = id.stream.rows;
        let fields = vec![
            id.column(DType::Primitive(PType::I64, NonNullable))?,
            label.column(DType::Utf8(NonNullable))?,
        ];
        groups.push(Arc::new(Plan::group(
            rows,
            schema(),
            Children::resident(fields),
        )?));
    }
    let plan = Plan::concat(schema(), groups)?;
    let Some(len) = footer.delete_bytes else {
        return Ok(plan);
    };
    let rows = plan.rows();
    let deleted = ColumnPlan::array(
        rows,
        DType::Bool(NonNullable),
        Span {
            object: 1,
            offset: 0,
            len,
        },
        move |b| {
            let mut flags = vec![false; usize::try_from(rows)?];
            for &pos in b.as_chunks::<8>().0 {
                flags[usize::try_from(u64::from_le_bytes(pos))?] = true;
            }
            Ok(BoolArray::from_iter(flags).into_array())
        },
    );
    Plan::deletes(Arc::new(plan), Arc::new(deleted))
}

/// Describe a file of the given byte length without reading it.
pub fn file(size: u64) -> VortexResult<Plan> {
    if size < 8 {
        return Err(vortex_err!("missing length"));
    }
    let footer = Cell::trailer(0, size, move |(tail, prefix)| {
        let end = tail.len() - 8;
        let len = u64::from_le_bytes(
            tail[end..]
                .try_into()
                .unwrap_or_else(|_| unreachable!("eight-byte trailer")),
        );
        if len > size - 8 || len > u32::MAX as u64 {
            return Err(vortex_err!("bad length"));
        }
        let plan = if len <= end as u64 {
            parse(&tail[end - usize::try_from(len)?..end])?
        } else if let Some(prefix) = prefix {
            parse(&[&prefix[..], &tail[..end]].concat())?
        } else {
            return Ok(Step::More(Span {
                object: 0,
                offset: size - 8 - len,
                len: u32::try_from(len - end as u64)?,
            }));
        };
        let plan = plan.holding_bytes(0, size - tail.len() as u64, tail.clone());
        Ok(Step::Ready(
            Arc::new(plan),
            tail.len() + prefix.map_or(0, |p| p.len()),
        ))
    });
    Ok(Plan::unopened(u64::MAX, schema(), footer))
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod writer;
