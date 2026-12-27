//! Same wire format, using only descriptions and the shared value decoders.
use scandal_next_format::{
    Bytes, Cell, Col, Deleted, Ends, Evidence, Exact, File, Integer, Node, Present, Rows, Unknown,
    any_of, concat, dict, known, nullable, parse, structure,
};
use vortex_array::IntoArray;
use vortex_array::arrays::{BoolArray, ConstantArray};
use vortex_array::dtype::{DType, Nullability::NonNullable, PType};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use super::{Block, Chunk, Footer, Index, Page, Plan, decode, schema, word, zones};

impl Block {
    fn bytes(self, file: File) -> VortexResult<Bytes> {
        let end = self
            .offset
            .checked_add(self.len.into())
            .ok_or_else(|| vortex_err!("block overflow"))?;
        file.bytes(self.offset..end)
    }
}

fn array(b: Bytes, dtype: DType) -> Node {
    Col::array(parse(b, move |b| decode(&dtype, &b)))
}

pub(super) fn indexed(file: File, dtype: &DType, pages: &[Page]) -> VortexResult<Node> {
    let ends = Ends::lengths(pages.iter().map(|p| p.data.rows))?;
    let parts = pages
        .iter()
        .map(|p| Ok(array(p.data.bytes(file)?, dtype.clone())));
    Ok(concat(ends, parts.collect::<VortexResult<Vec<_>>>()?))
}

fn stream(
    file: File,
    block: Block,
    dtype: DType,
    index: Option<Cell<Index>>,
) -> VortexResult<Node> {
    let ty = dtype.clone();
    let headers = parse(block.bytes(file)?, move |b| {
        let (mut at, mut counts, mut parts) = (0, vec![], vec![]);
        while at < b.len() {
            vortex_ensure!(b.len() - at >= 8, "short page header at {at}");
            counts.push(u64::from(word(&b[at..])));
            let len = word(&b[at + 4..]) as usize;
            at += 8;
            vortex_ensure!(len <= b.len() - at, "short page at {at}");
            parts.push(array(b.slice(at..at + len).into(), ty.clone()));
            at += len;
        }
        Ok(concat(Ends::lengths(counts)?, parts))
    })
    .weighing(move |_| block.len as usize);
    let mut routes = vec![headers.into()];
    if let Some(ix) = index {
        routes.push(parse(ix, move |ix| indexed(file, &dtype, &ix.pages)).into());
    }
    Ok(any_of(routes))
}

fn column(file: File, c: Chunk, dtype: DType) -> VortexResult<Node> {
    let n = c.stream.rows;
    let ix = if let Some(block) = c.index {
        let index = parse(block.bytes(file)?, |b| {
            serde_json::from_slice::<Index>(&b).map_err(|err| vortex_err!("{err}"))
        });
        Some(index.weighing(move |_| block.len as usize).cell())
    } else {
        None
    };
    let values = if let Some(d) = c.dictionary {
        let keys = DType::Primitive(PType::U32, NonNullable);
        let codes = stream(file, c.stream, keys.clone(), ix.clone())?;
        let entries = Col::new(
            dtype.clone(),
            Exact(d.rows),
            array(d.bytes(file)?, dtype.clone()),
        )?;
        dict(Integer(keys, codes), entries)
    } else {
        stream(file, c.stream, dtype.clone(), ix.clone())?
    };
    let valid = match c.validity {
        Some(v) => Col::array(parse(v.bytes(file)?, move |b| {
            vortex_ensure!(b.len() as u64 == n.div_ceil(8), "bad validity length");
            Ok(BoolArray::from_iter(
                (0..usize::try_from(n)?).map(|i| b[i / 8] & (1 << (i % 8)) != 0),
            )
            .into_array())
        })),
        None => Col::array(known(
            ConstantArray::new(true, usize::try_from(n)?).into_array(),
        )),
    };
    let ty = dtype.as_nullable();
    let table = zones(
        ty.clone(),
        &[Page {
            data: c.stream,
            stats: c.stats,
        }],
    )?;
    let mut col =
        nullable(values, Present(valid)).evidence([], Evidence::Zones(known(table).into()));
    if let Some(ix) = ix {
        col = col.holding(&ix).evidence(
            [],
            Evidence::Zones(parse(ix, move |ix| zones(ty.clone(), &ix.pages)).into()),
        );
    }
    Ok(col)
}

fn footer(file: File, b: &[u8]) -> VortexResult<Node<true>> {
    let footer: Footer = serde_json::from_slice(b).map_err(|err| vortex_err!("{err}"))?;
    let ends = Ends::lengths(footer.groups.iter().map(|g| g[0].stream.rows))?;
    let n = ends.total();
    let mut groups = vec![];
    for [id, label] in footer.groups {
        groups.push(structure(vec![
            column(file, id, DType::Primitive(PType::I64, NonNullable))?,
            column(file, label, DType::Utf8(NonNullable))?,
        ]));
    }
    let rows = concat(ends, groups);
    let Some(len) = footer.delete_bytes else {
        return Ok(rows);
    };
    let deletes = File {
        object: 1,
        len: len.into(),
    };
    let flags = Col::array(parse(deletes.bytes(0..deletes.len)?, move |b| {
        vortex_ensure!(b.len() % 8 == 0, "partial delete");
        let mut flags = vec![false; usize::try_from(n)?];
        for &pos in b.as_chunks::<8>().0 {
            let i = u64::from_le_bytes(pos);
            vortex_ensure!(i < n, "delete {i} outside file");
            flags[usize::try_from(i)?] = true;
        }
        Ok(BoolArray::from_iter(flags).into_array())
    }));
    Ok(Rows::deletes(rows, Deleted(flags)))
}

pub fn file(len: u64) -> VortexResult<Plan> {
    let file = File { object: 0, len };
    let root = file.trailer(
        8,
        |b| {
            Ok(u64::from_le_bytes(
                b.try_into()
                    .unwrap_or_else(|_| unreachable!("eight-byte trailer")),
            ))
        },
        move |b| footer(file, b),
    )?;
    Rows::new(schema(), Unknown, root)
}
