//! Offsets of flat column chunks in the compact footer.

use std::ops::Range;
use std::sync::{Arc, OnceLock};

use parquet::file::metadata::{RowGroupMetaData, SortingColumn};
use parquet::schema::types::{SchemaDescPtr, SchemaDescriptor, Type as SchemaType};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};

use super::compact::{Compact, I64, LIST, STRUCT};
use super::groups::legacy;

/// For flat columns the consumer of row-group statistics needs just one
/// leaf. Keep its location in the compact footer until that leaf is named.
pub(crate) struct Index {
    bytes: ByteBuffer,
    schema: Range<usize>,
    pub rows: Vec<i64>,
    starts: Vec<u32>,
    pub order: Vec<Option<Vec<SortingColumn>>>,
}

/// The Arrow statistics converter takes row groups. Give it the physical
/// descriptor of this leaf at slot zero, keeping file ordinals for I/O.
pub(super) struct Column {
    schema: SchemaDescPtr,
    groups: Vec<OnceLock<VortexResult<RowGroupMetaData>>>,
}

impl Index {
    pub(super) fn schema_bytes(&self) -> &[u8] {
        &self.bytes[self.schema.clone()]
    }

    pub(super) fn read(
        input: &mut Compact<'_>,
        bytes: &ByteBuffer,
        width: usize,
        schema: Range<usize>,
    ) -> Option<Self> {
        let mut starts = Vec::new();
        let mut rows = Vec::new();
        let mut order = Vec::new();
        for _ in input.list(STRUCT)? {
            let mut id = 0;
            if input.field(&mut id)?? != (1, LIST) || input.list(STRUCT)?.len() != width {
                return None;
            }
            for _ in 0..width {
                starts.push(u32::try_from(bytes.len() - input.0.len()).ok()?);
                input.skip(STRUCT)?;
            }
            let mut count = None;
            let mut size = None;
            let mut sort = None;
            while let Some((field, ty)) = input.field(&mut id)? {
                match (field, ty) {
                    (3, I64) => count = Some(input.int()?),
                    (2, I64) => size = Some(input.int()?),
                    (4, LIST) => {
                        sort = Some(
                            input
                                .list(STRUCT)?
                                .map(|_| input.sort_key())
                                .collect::<Option<Vec<_>>>()?,
                        )
                    }
                    _ => input.skip(ty)?,
                }
            }
            size?;
            rows.push(count?);
            order.push(sort);
        }
        Some(Self {
            bytes: bytes.clone(),
            schema,
            rows,
            starts,
            order,
        })
    }

    /// Collect physical starts without constructing unrequested column statistics.
    pub(super) fn boundaries(&self, offsets: &mut Vec<u64>) -> Option<()> {
        for &start in &self.starts {
            let mut input = Compact(&self.bytes[start as usize..]);
            let mut id = 0;
            while let Some(field) = input.field(&mut id)? {
                match field {
                    // ColumnMetaData within ColumnChunk.
                    (3, STRUCT) => {
                        let mut inner = 0;
                        while let Some(field) = input.field(&mut inner)? {
                            match field {
                                // Data, index, dictionary and Bloom filter offsets.
                                (9..=11 | 14, I64) => offsets.push(input.int()?.try_into().ok()?),
                                (_, ty) => input.skip(ty)?,
                            }
                        }
                    }
                    // Offset and column indexes.
                    (4 | 6, I64) => offsets.push(input.int()?.try_into().ok()?),
                    (_, ty) => input.skip(ty)?,
                }
            }
        }
        Some(())
    }

    pub fn weight(&self) -> usize {
        self.bytes.len()
            + self.rows.capacity() * 8
            + self.starts.capacity() * 4
            + self.order.capacity() * size_of::<Option<Vec<SortingColumn>>>()
            + self
                .order
                .iter()
                .flatten()
                .map(|v| v.capacity() * size_of::<SortingColumn>())
                .sum::<usize>()
    }

    pub(super) fn column(&self, schema: &SchemaDescriptor, leaf: usize) -> VortexResult<Column> {
        let field = Arc::clone(&schema.root_schema().get_fields()[leaf]);
        let root = SchemaType::group_type_builder(schema.root_schema().name())
            .with_fields(vec![field])
            .build()
            .map_err(|e| vortex_err!("{e}"))?;
        Ok(Column {
            schema: Arc::new(SchemaDescriptor::new(Arc::new(root))),
            groups: self.rows.iter().map(|_| OnceLock::new()).collect(),
        })
    }

    pub(super) fn group<'a>(
        &self,
        column: &'a Column,
        schema: &SchemaDescriptor,
        group: usize,
        leaf: usize,
        fallback: &OnceLock<VortexResult<parquet::file::metadata::ParquetMetaData>>,
    ) -> VortexResult<&'a RowGroupMetaData> {
        column.groups[group]
            .get_or_init(|| {
                let pos = self.starts[group * schema.num_columns() + leaf] as usize;
                let chunk = match Compact(&self.bytes[pos..]).column(&schema.column(leaf)) {
                    Some(chunk) => chunk,
                    // Extensions outside the compact subset retain the conservative reader.
                    None => fallback
                        .get_or_init(|| legacy(&self.bytes).map_err(|e| vortex_err!("{e}")))
                        .as_ref()
                        .map_err(Clone::clone)?
                        .row_groups()
                        .get(group)
                        .and_then(|g| g.columns().get(leaf))
                        .ok_or_else(|| vortex_err!("missing Parquet column"))?
                        .clone(),
                };
                RowGroupMetaData::builder(Arc::clone(&column.schema))
                    .set_num_rows(self.rows[group])
                    .set_column_metadata(vec![chunk])
                    .build()
                    .map_err(|e| vortex_err!("{e}"))
            })
            .as_ref()
            .map_err(Clone::clone)
    }
}
