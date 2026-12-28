//! parquet-rs 60.2 drops explicit false exactness flags on numeric statistics.
//! Decode the row groups directly into its builders, preserving both flags.
//! Leave schema, logical types, column orders and file annotations to parquet-rs.

use std::sync::Arc;
use parquet::schema::types::{SchemaDescriptor, Type as SchemaType};
use parquet::basic::{CompressionCodec, EncodingMask, Type};
use parquet::data_type::{ByteArray, FixedLenByteArray, Int96};
use parquet::file::metadata::{
    ColumnChunkMetaData, ColumnChunkMetaDataBuilder, ParquetMetaData, ParquetMetaDataOptions,
    ParquetMetaDataReader, RowGroupMetaData, SortingColumn,
};
use parquet::file::statistics::{Statistics, ValueStatistics};
use parquet::schema::types::{ColumnDescPtr, SchemaDescPtr};

use super::compact::{BINARY, Compact, FALSE, I16, I32, I64, LIST, STRUCT, TRUE};

/// For flat columns the consumer of row-group statistics needs just one
/// leaf. Keep its location in the compact footer until that leaf is named.
pub(crate) struct Index {
    bytes: Vec<u8>,
    pub rows: Vec<i64>,
    starts: Vec<u32>,
}

impl Index {
    pub fn weight(&self) -> usize {
        self.bytes.capacity() + self.rows.capacity() * 8 + self.starts.capacity() * 4
    }

    pub fn column(&self, metadata: &ParquetMetaData, leaf: usize) -> Option<Vec<RowGroupMetaData>> {
        let schema = metadata.file_metadata().schema_descr();
        let desc = schema.column(leaf);
        let field = Arc::clone(&schema.root_schema().get_fields()[leaf]);
        let root = SchemaType::group_type_builder(schema.root_schema().name())
            .with_fields(vec![field]).build().ok()?;
        let projected = Arc::new(SchemaDescriptor::new(Arc::new(root)));
        self.rows.iter().enumerate().map(|(i, &rows)| {
            let pos = self.starts[i * schema.num_columns() + leaf] as usize;
            let col = Compact(&self.bytes[pos..]).column(&desc)?;
            RowGroupMetaData::builder(Arc::clone(&projected))
                .set_num_rows(rows).set_column_metadata(vec![col]).build().ok()
        }).collect()
    }

    pub fn fallback(&self) -> parquet::errors::Result<ParquetMetaData> {
        legacy(&self.bytes)
    }
}

pub(super) fn decode(bytes: &[u8], full: bool) -> Option<(ParquetMetaData, Option<Index>)> {
    let mut input = Compact(bytes);
    let mut id = 0;
    // Keep the file envelope, replacing the two lists already decoded
    // below by empty lists. Both have struct elements.
    let mut envelope = Vec::new();
    let mut start = bytes;
    let mut schema = None;
    while let Some((field, ty)) = input.field(&mut id)? {
        match (field, ty) {
            (2, LIST) => {
                schema = Some(ParquetMetaDataReader::decode_schema(bytes).ok()?);
                envelope.extend_from_slice(&start[..start.len() - input.0.len()]);
                envelope.push(STRUCT);
                input.skip(LIST)?;
                start = input.0;
            }
            (4, LIST) => {
                let schema = schema?;
                envelope.extend_from_slice(&start[..start.len() - input.0.len()]);
                envelope.push(STRUCT);
                let flat = schema.root_schema().get_fields().iter().all(|t| t.is_primitive());
                if !full && flat {
                    let mut starts = Vec::new();
                    let mut rows = Vec::new();
                    for _ in input.list(STRUCT)? {
                        let mut id = 0;
                        if input.field(&mut id)?? != (1, LIST)
                            || input.list(STRUCT)?.len() != schema.num_columns() { return None; }
                        for _ in 0..schema.num_columns() {
                            starts.push(u32::try_from(bytes.len() - input.0.len()).ok()?);
                            input.skip(STRUCT)?;
                        }
                        let mut count = None;
                        while let Some((field, ty)) = input.field(&mut id)? {
                            match (field, ty) {
                                (3, I64) => count = Some(input.int()?),
                                // A declared order belongs to the original schema.
                                (4, LIST) => return decode(bytes, true),
                                _ => input.skip(ty)?,
                            }
                        }
                        rows.push(count?);
                    }
                    envelope.extend_from_slice(input.0);
                    let opts = ParquetMetaDataOptions::default().with_schema(schema);
                    let metadata = ParquetMetaDataReader::decode_metadata_with_options(&envelope, Some(&opts)).ok()?;
                    return Some((metadata, Some(Index { bytes: bytes.to_vec(), rows, starts })));
                }
                let mut groups = Vec::new();
                for _ in input.list(STRUCT)? {
                    groups.push(input.group(&schema)?)
                }
                if groups.iter().all(|g| g.ordinal().is_none()) {
                    groups = groups
                        .into_iter()
                        .enumerate()
                        .map(|(i, group)| {
                            group
                                .into_builder()
                                .set_ordinal(i32::try_from(i).ok()?)
                                .build()
                                .ok()
                        })
                        .collect::<Option<_>>()?;
                }
                envelope.extend_from_slice(input.0);
                let opts = ParquetMetaDataOptions::default().with_schema(schema);
                let metadata =
                    ParquetMetaDataReader::decode_metadata_with_options(&envelope, Some(&opts))
                        .ok()?;
                return Some((metadata.into_builder().set_row_groups(groups).build(), None));
            }
            _ => input.skip(ty)?,
        }
    }
    None
}

impl Compact<'_> {
    fn group(&mut self, schema: &SchemaDescPtr) -> Option<RowGroupMetaData> {
        let mut group = RowGroupMetaData::builder(std::sync::Arc::clone(schema));
        let mut id = 0;
        let mut rows = None;
        let mut size = None;
        let mut columns = None;
        while let Some(field) = self.field(&mut id)? {
            match field {
                (1, LIST) => {
                    if self.list(STRUCT)?.len() != schema.num_columns() {
                        return None;
                    }
                    let mut chunks = Vec::with_capacity(schema.num_columns());
                    for desc in schema.columns() {
                        chunks.push(self.column(desc)?);
                    }
                    columns = Some(chunks);
                }
                (2, I64) => size = Some(self.int()?),
                (3, I64) => rows = Some(self.int()?),
                (4, LIST) => {
                    let keys = self
                        .list(STRUCT)?
                        .map(|_| self.sort_key())
                        .collect::<Option<Vec<_>>>()?;
                    group = group.set_sorting_columns(Some(keys));
                }
                (5, I64) => group = group.set_file_offset(self.int()?),
                (7, I16) => group = group.set_ordinal(i16::try_from(self.int()?).ok()?.into()),
                (_, ty) => self.skip(ty)?,
            }
        }
        group
            .set_column_metadata(columns?)
            .set_num_rows(rows?)
            .set_total_byte_size(size?)
            .build()
            .ok()
    }

    fn sort_key(&mut self) -> Option<SortingColumn> {
        let mut id = 0;
        let mut column = None;
        let mut desc = None;
        let mut nulls = None;
        while let Some(field) = self.field(&mut id)? {
            match field {
                (1, I32) => column = Some(self.int()?.try_into().ok()?),
                (2, ty @ (TRUE | FALSE)) => desc = Some(ty == TRUE),
                (3, ty @ (TRUE | FALSE)) => nulls = Some(ty == TRUE),
                _ => return None,
            }
        }
        Some(SortingColumn {
            column_idx: column?,
            descending: desc?,
            nulls_first: nulls?,
        })
    }

    fn column(&mut self, desc: &ColumnDescPtr) -> Option<ColumnChunkMetaData> {
        // The parquet-rs setters consume the whole builder. Keep it out of
        // both field loops so each Thrift tag only writes its own value.
        let mut id = 0;
        let mut path = None;
        let mut offset = None;
        let mut chunk = None;
        let (mut oi, mut oi_len, mut ci, mut ci_len) = (None, None, None, None);
        while let Some(field) = self.field(&mut id)? {
            match field {
                (1, BINARY) => path = Some(std::str::from_utf8(self.bytes()?).ok()?.to_owned()),
                (2, I64) => offset = Some(self.int()?),
                (3, STRUCT) => chunk = Some(self.chunk(desc)?),
                (4, I64) => oi = Some(self.int()?),
                (5, I32) => oi_len = Some(self.int()?.try_into().ok()?),
                (6, I64) => ci = Some(self.int()?),
                (7, I32) => ci_len = Some(self.int()?.try_into().ok()?),
                _ => return None,
            }
        }
        // The builder can only represent the modern zero file_offset.
        if offset? != 0 {
            return None;
        }
        let mut col = chunk?;
        if let Some(path) = path {
            col = col.set_file_path(path);
        }
        col.set_offset_index_offset(oi)
            .set_offset_index_length(oi_len)
            .set_column_index_offset(ci)
            .set_column_index_length(ci_len)
            .build()
            .ok()
    }

    fn chunk(&mut self, desc: &ColumnDescPtr) -> Option<ColumnChunkMetaDataBuilder> {
        let physical = desc.physical_type();
        let mut id = 0;
        // Compact::field requires increasing ids, so read the required
        // prefix in order. Other layouts go through the legacy reader.
        if self.field(&mut id)?? != (1, I32)
            || self.int()? != physical as i64
            || self.field(&mut id)?? != (2, LIST)
        {
            return None;
        }
        let mut bits = 0;
        for _ in self.list(I32)? {
            bits |= self.encoding()?;
        }
        if self.field(&mut id)?? != (3, LIST) {
            return None;
        }
        for _ in self.list(BINARY)? {
            self.bytes()?;
        }
        if self.field(&mut id)?? != (4, I32) {
            return None;
        }
        let codec = *CompressionCodec::VARIANTS.get(usize::try_from(self.int()?).ok()?)?;
        let mut required = |key| {
            (self.field(&mut id)?? == (key, I64))
                .then(|| self.int())
                .flatten()
        };
        let values = required(5)?;
        let raw = required(6)?;
        let compressed = required(7)?;
        let (mut data, mut index, mut dict) = (None, None, None);
        let (mut stats, mut pages, mut bloom, mut bloom_len) = (None, None, None, None);
        let mut col = ColumnChunkMetaData::builder(std::sync::Arc::clone(desc));
        while let Some(field) = self.field(&mut id)? {
            match field {
                (8, LIST) => self.skip(LIST)?,
                (9, I64) => data = Some(self.int()?),
                (10, I64) => index = Some(self.int()?),
                (11, I64) => dict = Some(self.int()?),
                (12, STRUCT) => stats = Some(self.statistics(physical)?),
                (13, LIST) => pages = Some(self.page_encodings()?),
                (14, I64) => bloom = Some(self.int()?),
                (15, I32) => bloom_len = Some(self.int()?.try_into().ok()?),
                (16, STRUCT) => col = self.sizes(col)?,
                _ => return None,
            }
        }
        col = col
            .set_encodings_mask(EncodingMask::try_new(bits).ok()?)
            .set_compression_codec(codec)
            .set_num_values(values)
            .set_total_uncompressed_size(raw)
            .set_total_compressed_size(compressed)
            .set_data_page_offset(data?)
            .set_index_page_offset(index)
            .set_dictionary_page_offset(dict)
            .set_bloom_filter_offset(bloom)
            .set_bloom_filter_length(bloom_len);
        if let Some(stats) = stats {
            col = col.set_statistics(stats);
        }
        if let Some(pages) = pages {
            col = col.set_page_encoding_stats_mask(pages);
        }
        Some(col)
    }

    fn sizes(&mut self, mut col: ColumnChunkMetaDataBuilder) -> Option<ColumnChunkMetaDataBuilder> {
        let mut id = 0;
        while let Some(field) = self.field(&mut id)? {
            col = match field {
                (1, I64) => col.set_unencoded_byte_array_data_bytes(Some(self.int()?)),
                (2 | 3, LIST) => {
                    let hist = self
                        .list(I64)?
                        .map(|_| self.int())
                        .collect::<Option<Vec<_>>>()?;
                    if id == 2 {
                        col.set_repetition_level_histogram(Some(hist.into()))
                    } else {
                        col.set_definition_level_histogram(Some(hist.into()))
                    }
                }
                _ => return None,
            };
        }
        Some(col)
    }

    fn encoding(&mut self) -> Option<i32> {
        1_i32.checked_shl(self.int()?.try_into().ok()?)
    }

    fn page_encodings(&mut self) -> Option<EncodingMask> {
        let mut bits = 0;
        for _ in self.list(STRUCT)? {
            let mut id = 0;
            let mut page = None;
            let mut encoding = None;
            let mut count = None;
            while let Some(field) = self.field(&mut id)? {
                match field {
                    (1, I32) => page = Some(self.int()?),
                    (2, I32) => encoding = Some(self.encoding()?),
                    (3, I32) => count = Some(self.int()?),
                    _ => return None,
                }
            }
            let count = count?;
            match page? {
                0 | 3 if count > 0 => bits |= encoding?,
                0..=3 => {
                    encoding?;
                }
                _ => return None,
            }
        }
        EncodingMask::try_new(bits).ok()
    }

    fn statistics(&mut self, ty: Type) -> Option<Statistics> {
        let mut id = 0;
        let mut bounds = [None; 4];
        let (mut min_exact, mut max_exact) = (false, false);
        let (mut nulls, mut distinct, mut nans) = (None, None, None);
        while let Some(field) = self.field(&mut id)? {
            match field {
                (1 | 2, BINARY) => bounds[id as usize - 1] = Some(self.bytes()?),
                (3, I64) => nulls = Some(self.int()?.try_into().ok()?),
                (4, I64) => distinct = Some(self.int()?.try_into().ok()?),
                (5 | 6, BINARY) => bounds[id as usize - 3] = Some(self.bytes()?),
                (7, t @ (TRUE | FALSE)) => max_exact = t == TRUE,
                (8, t @ (TRUE | FALSE)) => min_exact = t == TRUE,
                (9, I64) => nans = Some(self.int()?.try_into().ok()?),
                _ => return None,
            }
        }
        let [old_max, old_min, max, min] = bounds;
        let old = min.is_none() && max.is_none();
        let (min, max) = if old { (old_min, old_max) } else { (min, max) };
        macro_rules! values {
            ($variant:ident, $decode:expr) => {{
                let decode = $decode;
                let min = if let Some(b) = min {
                    Some(decode(b)?)
                } else {
                    None
                };
                let max = if let Some(b) = max {
                    Some(decode(b)?)
                } else {
                    None
                };
                Statistics::$variant(
                    ValueStatistics::new(min, max, distinct, nulls, old)
                        .with_min_is_exact(min_exact)
                        .with_max_is_exact(max_exact)
                        .with_nan_count(nans),
                )
            }};
        }
        Some(match ty {
            Type::BOOLEAN => values!(Boolean, |b: &[u8]| Some(*b.first()? != 0)),
            Type::INT32 => values!(Int32, |b: &[u8]| Some(i32::from_le_bytes(
                b.try_into().ok()?
            ))),
            Type::INT64 => values!(Int64, |b: &[u8]| Some(i64::from_le_bytes(
                b.try_into().ok()?
            ))),
            Type::FLOAT => values!(Float, |b: &[u8]| Some(f32::from_le_bytes(
                b.try_into().ok()?
            ))),
            Type::DOUBLE => values!(Double, |b: &[u8]| Some(f64::from_le_bytes(
                b.try_into().ok()?
            ))),
            Type::BYTE_ARRAY => values!(ByteArray, |b: &[u8]| Some(ByteArray::from(b.to_vec()))),
            Type::FIXED_LEN_BYTE_ARRAY => values!(FixedLenByteArray, |b: &[u8]| Some(
                FixedLenByteArray::from(b.to_vec())
            )),
            Type::INT96 => values!(Int96, |b: &[u8]| {
                let ([a, b, c], []) = b.as_chunks::<4>() else {
                    return None;
                };
                let mut value = Int96::new();
                value.set_data(
                    u32::from_le_bytes(*a),
                    u32::from_le_bytes(*b),
                    u32::from_le_bytes(*c),
                );
                Some(value)
            }),
        })
    }
}

/// For fields that the public builders cannot set (legacy offsets, geo
/// statistics), keep parquet-rs support. Never publish inferred precision,
/// even to a binder that consumes the physical metadata directly.
pub(super) fn legacy(bytes: &[u8]) -> parquet::errors::Result<ParquetMetaData> {
    let mut file = ParquetMetaDataReader::decode_metadata(bytes)?.into_builder();
    for group in file.take_row_groups() {
        let mut group = group.into_builder();
        let mut columns = group.take_columns();
        for column in &mut columns {
            let Some(stats) = column.statistics() else {
                continue;
            };
            macro_rules! conservative {
                ($v:ident, $s:expr) => {
                    Statistics::$v($s.clone().with_min_is_exact(false).with_max_is_exact(false))
                };
            }
            let stats = match stats {
                Statistics::Boolean(v) => conservative!(Boolean, v),
                Statistics::Int32(v) => conservative!(Int32, v),
                Statistics::Int64(v) => conservative!(Int64, v),
                Statistics::Int96(v) => conservative!(Int96, v),
                Statistics::Float(v) => conservative!(Float, v),
                Statistics::Double(v) => conservative!(Double, v),
                Statistics::ByteArray(_) | Statistics::FixedLenByteArray(_) => continue,
            };
            *column = column
                .clone()
                .into_builder()
                .set_statistics(stats)
                .build()?;
        }
        file = file.add_row_group(group.set_column_metadata(columns).build()?);
    }
    Ok(file.build())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_plain_pages_do_not_change_dictionary_encoding() {
        // Two PageEncodingStats entries, PLAIN x 0 and RLE_DICTIONARY x 1.
        let data = [
            0x2c, 0x15, 0, 0x15, 0, 0x15, 0, 0, 0x15, 0, 0x15, 16, 0x15, 2, 0,
        ];
        assert_eq!(
            Compact(&data).page_encodings(),
            EncodingMask::try_new(1 << 8).ok()
        );
    }
}
