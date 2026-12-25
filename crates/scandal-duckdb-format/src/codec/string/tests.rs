use vortex_array::dtype::DType;

use super::*;
use crate::DuckDbSession;
use crate::deser::DataBlockPointer;
use crate::types::DuckDbStats;
use vortex_array::VortexSessionExecute;
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::{Dict, VarBinViewArray};
use vortex_array::dtype::Nullability;
use vortex_buffer::{BitBuffer, ByteBuffer};

#[test]
fn independent_dictionaries_slice_validity_in_selection_order() -> VortexResult<()> {
    let col = DuckDbColumnDef {
        name: "key".into(),
        duckdb_type: DuckDbType::Varchar,
        nullable: true,
        vortex_dtype: DType::Utf8(Nullability::Nullable),
    };
    let segment = |row_start, block_id, compression| DuckDbSegmentDesc {
        row_start,
        tuple_count: 4,
        block: DataBlockPointer {
            block_id,
            offset: 0,
        },
        compression,
        stats: DuckDbStats {
            has_null: true,
            has_no_null: true,
            distinct_count: 1,
            min_val: None,
            max_val: None,
            min_is_exact: false,
            max_is_exact: false,
            max_string_length: None,
        },
        overflow_blocks: vec![],
        byte_size: None,
    };
    let segments = [
        segment(0, 1, DuckDbCompression::Dictionary),
        segment(4, 2, DuckDbCompression::DictFsst),
    ];
    let mut blocks = BlockPayloadMap::default();
    // Code 1 refers to a different value in each segment.
    let mut dict: Vec<_> = [1u32, 33, 24, 2, 1, 15, 0, 1]
        .into_iter()
        .flat_map(u32::to_le_bytes)
        .collect();
    dict.push(b'a');
    blocks.insert(1, ByteBuffer::from(dict));
    let fsst: Vec<_> = [1u32, 2, 0x10100, 0, 98, 0, 2, 0, 15]
        .into_iter()
        .flat_map(u32::to_le_bytes)
        .collect();
    blocks.insert(2, ByteBuffer::from(fsst));
    for segment in &segments {
        let selected = RowSet::from_indices(vec![1, 3])?;
        let validity = DecodedValidity::Bitmap(BitBuffer::from_iter([false, true]));
        let codes = StringDecoder::segment_codes(segment, &blocks, &selected, &validity)?;
        assert_eq!(codes.as_slice::<u32>(), &[0, 1]);
    }
    let rows = RowSet::from_indices(vec![1, 3, 4, 6, 7])?;
    let validity = DecodedValidity::Bitmap(BitBuffer::from_iter([true, false, false, true, true]));
    let array = StringDecoder::decode_varbin_column(&col, &segments, &blocks, &rows, &validity)?;
    let mut ctx = DuckDbSession::new().create_execution_ctx();
    let values = array.execute::<VarBinViewArray>(&mut ctx)?;
    let valid = values.validity()?.execute_mask(values.len(), &mut ctx)?;
    assert_eq!(
        valid.iter().collect::<Vec<_>>(),
        [true, false, false, true, true]
    );
    assert_eq!(values.bytes_at(0).as_slice(), b"a");
    assert_eq!(values.bytes_at(3).as_slice(), b"b");
    assert_eq!(values.bytes_at(4).as_slice(), b"b");
    Ok(())
}

#[test]
fn dict_values_cache_reuses_decoded_dictionary_across_splits() -> VortexResult<()> {
    let col = DuckDbColumnDef {
        name: "key".into(),
        duckdb_type: DuckDbType::Varchar,
        nullable: true,
        vortex_dtype: DType::Utf8(Nullability::Nullable),
    };
    let segment = |row_start, block_id, compression| DuckDbSegmentDesc {
        row_start,
        tuple_count: 4,
        block: DataBlockPointer {
            block_id,
            offset: 0,
        },
        compression,
        stats: DuckDbStats {
            has_null: true,
            has_no_null: true,
            distinct_count: 1,
            min_val: None,
            max_val: None,
            min_is_exact: false,
            max_is_exact: false,
            max_string_length: None,
        },
        overflow_blocks: vec![],
        byte_size: None,
    };
    let segments = [
        segment(0, 1, DuckDbCompression::Dictionary),
        segment(4, 2, DuckDbCompression::DictFsst),
    ];
    let mut blocks = BlockPayloadMap::default();
    let mut dict: Vec<_> = [1u32, 33, 24, 2, 1, 15, 0, 1]
        .into_iter()
        .flat_map(u32::to_le_bytes)
        .collect();
    dict.push(b'a');
    blocks.insert(1, ByteBuffer::from(dict));
    let fsst: Vec<_> = [1u32, 2, 0x10100, 0, 98, 0, 2, 0, 15]
        .into_iter()
        .flat_map(u32::to_le_bytes)
        .collect();
    blocks.insert(2, ByteBuffer::from(fsst));

    let cache = SegmentDictCache::new(segments.len());

    // Two disjoint splits on the Dictionary segment share the exact same values ArrayRef.
    let d1 = StringDecoder::decode_varbin_column_cached(
        &col,
        &segments,
        &blocks,
        &RowSet::from_range(0..2),
        &DecodedValidity::AllValid,
        Some(&cache),
    )?;
    let d2 = StringDecoder::decode_varbin_column_cached(
        &col,
        &segments,
        &blocks,
        &RowSet::from_range(2..4),
        &DecodedValidity::AllValid,
        Some(&cache),
    )?;
    let d1_dict = d1
        .as_opt::<Dict>()
        .ok_or_else(|| vortex_err!("expected DictArray for Dictionary split 1"))?;
    let d2_dict = d2
        .as_opt::<Dict>()
        .ok_or_else(|| vortex_err!("expected DictArray for Dictionary split 2"))?;
    assert_eq!(d1_dict.values().addr(), d2_dict.values().addr());

    // Two disjoint splits on the DictFsst segment share the exact same values ArrayRef.
    let f1 = StringDecoder::decode_varbin_column_cached(
        &col,
        &segments,
        &blocks,
        &RowSet::from_range(4..6),
        &DecodedValidity::AllValid,
        Some(&cache),
    )?;
    let f2 = StringDecoder::decode_varbin_column_cached(
        &col,
        &segments,
        &blocks,
        &RowSet::from_range(6..8),
        &DecodedValidity::AllValid,
        Some(&cache),
    )?;
    let f1_dict = f1
        .as_opt::<Dict>()
        .ok_or_else(|| vortex_err!("expected DictArray for DictFsst split 1"))?;
    let f2_dict = f2
        .as_opt::<Dict>()
        .ok_or_else(|| vortex_err!("expected DictArray for DictFsst split 2"))?;
    assert_eq!(f1_dict.values().addr(), f2_dict.values().addr());
    assert_ne!(d1_dict.values().addr(), f1_dict.values().addr());

    let mut ctx = DuckDbSession::new().create_execution_ctx();
    let v_f2 = f2.execute::<VarBinViewArray>(&mut ctx)?;
    assert_eq!(v_f2.bytes_at(0).as_slice(), b"b");
    assert_eq!(v_f2.bytes_at(1).as_slice(), b"b");
    Ok(())
}
