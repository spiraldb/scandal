//! Toy columnar file. Object 0 is the data file.
use std::sync::Arc;

use scandal_next::plan::{Cell, Children, ColumnPlan, Plan, Span, Step};
use serde::{Deserialize, Serialize};
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, Nullability::NonNullable, PType, StructFields};
use vortex_array::IntoArray;
use vortex_error::{VortexResult, vortex_err};

#[derive(Serialize, Deserialize)]
struct Block {
    offset: u64,
    len: u32,
    rows: u64,
}

impl Block {
    fn span(&self) -> Span {
        Span { object: 0, offset: self.offset, len: self.len }
    }
}

fn schema() -> DType {
    DType::Struct(StructFields::new(["id"].into(), vec![DType::Primitive(PType::I64, NonNullable)]), NonNullable)
}

fn parse(bytes: &[u8]) -> VortexResult<Plan> {
    let block: Block = serde_json::from_slice(bytes).map_err(|e| vortex_err!("{e}"))?;
    let id = ColumnPlan::array(block.rows, DType::Primitive(PType::I64, NonNullable), block.span(), |bytes| {
        Ok(PrimitiveArray::from_iter(bytes.chunks_exact(8).map(|b| {
            !i64::from_le_bytes(b.try_into().unwrap())
        })).into_array())
    });
    Plan::group(block.rows, schema(), Children::resident(vec![Arc::new(id)]))
}

pub fn file(size: u64) -> VortexResult<Plan> {
    if size < 8 {
        return Err(vortex_err!("missing length"));
    }
    let footer = Cell::trailer(0, size, move |(tail, prefix)| {
        let end = tail.len() - 8;
        let len = u64::from_le_bytes(tail[end..].try_into().unwrap());
        if len > size - 8 || len > u32::MAX as u64 {
            return Err(vortex_err!("bad length"));
        }
        let plan = if len as usize <= end {
            parse(&tail[end - len as usize..end])?
        } else if let Some(prefix) = prefix {
            parse(&[&prefix[..], &tail[..end]].concat())?
        } else {
            return Ok(Step::More(Span { object: 0, offset: size - 8 - len, len: len as u32 - end as u32 }));
        };
        Ok(Step::Ready(Arc::new(plan), len as usize))
    });
    Ok(Plan::unopened(u64::MAX, schema(), footer))
}

#[cfg(test)]
mod tests;
