use vortex_array::dtype::DType;

use super::*;
use crate::deser::DataBlockPointer;
use crate::types::DuckDbStats;
use scandal::session::new_scan_session;
use vortex_array::arrays::{ChunkedArray, DictArray, VarBinViewArray};
use vortex_array::dtype::Nullability;
use vortex_array::{IntoArray, VortexSessionExecute};
use vortex_buffer::{BitBuffer, ByteBuffer};

#[test]
fn independent_dictionaries_slice_validity_in_selection_order() -> VortexResult<()> {
    let col = DuckDbColumnDef {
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
    let mut chunks = Vec::new();
    for (segment, rows, flags) in [
        (&segments[0], vec![1, 3], vec![true, false]),
        (&segments[1], vec![0, 2, 3], vec![false, true, true]),
    ] {
        let selected = RowSet::from_indices(rows)?;
        let validity = DecodedValidity::Bitmap(BitBuffer::from_iter(flags));
        let codes = StringDecoder::segment_codes(segment, &blocks, &selected, &validity)?;
        let values = StringDecoder::segment_values(&col, segment, &blocks)?
            .ok_or_else(|| vortex_err!("expected dictionary entries"))?;
        chunks.push(DictArray::try_new(codes.into_array(), values)?.into_array());
    }
    let array = ChunkedArray::try_new(chunks, col.vortex_dtype)?.into_array();
    let mut ctx = new_scan_session().create_execution_ctx();
    let values = array.execute::<VarBinViewArray>(&mut ctx)?;
    let valid = values.validity()?.execute_mask(values.len(), &mut ctx)?;
    assert_eq!(
        valid.iter().collect::<Vec<_>>(),
        [true, false, false, true, true]
    );
    assert_eq!(values.bytes_at(0).as_slice(), b"a");
    assert_eq!(values.bytes_at(3).as_slice(), b"b");
    assert_eq!(values.bytes_at(4).as_slice(), b"b");
    // A null dictionary row needs no entry, even with an out-of-range code.
    let mut invalid: Vec<_> = [1u32, 37, 28, 2, 2, u32::MAX, u32::MAX, 0, 1]
        .into_iter()
        .flat_map(u32::to_le_bytes)
        .collect();
    invalid.push(b'a');
    blocks.insert(1, ByteBuffer::from(invalid));
    let codes = |validity| {
        StringDecoder::segment_codes(&segments[0], &blocks, &RowSet::from_range(0..1), &validity)
    };
    assert!(codes(DecodedValidity::AllValid).is_err());
    assert_eq!(codes(DecodedValidity::AllInvalid)?.as_slice::<u32>(), &[0]);
    Ok(())
}
