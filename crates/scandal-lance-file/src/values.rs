//! Lance's decompressed blocks as arrays.

use arrow::array::{Array, ArrayData, BooleanBufferBuilder, make_array, new_null_array};
use arrow::buffer::{BooleanBuffer, Buffer, NullBuffer};
use arrow::datatypes::{DataType, Field};
use bytes::Bytes;
use lance_encoding::buffer::LanceBuffer;
use lance_encoding::compression::{
    BlockDecompressor, DecompressionStrategy, DefaultDecompressionStrategy,
};
#[cfg(test)]
use lance_encoding::data::VariableWidthBlock;
use lance_encoding::data::{DataBlock, FixedWidthDataBlock};
use lance_encoding::format::metadata::CompressiveEncoding;
use prost::Message;
use scandal::plan::{Cell, Span, Step};
use vortex_array::arrays::VarBinArray;
use vortex_array::dtype::DType;
#[cfg(test)]
use vortex_array::dtype::PType;
use vortex_array::memory::MemorySessionExt;
use vortex_array::{ArrayRef, IntoArray, VortexSessionExecute};
use vortex_arrow::ArrowSessionExt;
use vortex_buffer::{Alignment, Buffer as TypedBuffer, ByteBuffer};
use vortex_error::VortexExpect;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure};
use vortex_mask::Mask;
use vortex_session::VortexSession;

use crate::external;
use crate::page::Pages;

/// Nulls are made only when there is one.
#[derive(Default)]
pub(crate) struct Validity {
    rows: usize,
    bits: Option<BooleanBufferBuilder>,
}

impl Validity {
    pub fn valid(&mut self, rows: usize) {
        self.rows += rows;
        if let Some(bits) = &mut self.bits {
            bits.append_n(rows, true)
        }
    }
    /// A level is 0 for a value and 1 for null.
    pub fn levels(&mut self, levels: &[u16]) {
        if self.bits.is_none() && levels.iter().all(|&level| level == 0) {
            return self.valid(levels.len());
        }
        let rows = self.rows;
        let bits = self.bits.get_or_insert_with(|| {
            let mut bits = BooleanBufferBuilder::new(rows + levels.len());
            bits.append_n(rows, true);
            bits
        });
        levels.iter().for_each(|&level| bits.append(level == 0));
        self.rows += levels.len();
    }
    pub fn finish(self) -> Option<NullBuffer> {
        self.bits.map(|mut bits| NullBuffer::new(bits.finish()))
    }
}

/// Levels of a block, as 16 bit integers.
pub(crate) fn levels(
    decompressor: &dyn BlockDecompressor,
    bytes: LanceBuffer,
    count: u64,
) -> VortexResult<Vec<u16>> {
    let block = decompressor
        .decompress(Some(bytes), count)
        .map_err(external)?;
    let Some(block) = block.as_fixed_width() else {
        vortex_bail!("Lance levels that are not integers")
    };
    vortex_ensure!(
        block.bits_per_value == 16 && block.num_values == count,
        "{} Lance levels, not {count}",
        block.num_values
    );
    Ok(raw_levels(&block.data))
}

pub(crate) fn raw_levels(bytes: &[u8]) -> Vec<u16> {
    bytes
        .as_chunks()
        .0
        .iter()
        .map(|&level| u16::from_le_bytes(level))
        .collect()
}

// Bytes carries the visible length across the Arrow version boundary.
// Release a larger backing allocation while its capacity is still known.
fn resident(bytes: Bytes, capacity: usize, session: &VortexSession) -> Bytes {
    let padding = Alignment::DEFAULT_ALIGNMENT.as_usize();
    if capacity > bytes.len().saturating_add(padding) {
        session.allocator().copy_from(&bytes).freeze().into_bytes()
    } else {
        bytes
    }
}

/// Both stored constants and dictionaries hold all their values in one page buffer.
#[derive(Eq, PartialEq, Ord, PartialOrd, Hash)]
pub(crate) enum Stored {
    Constant,
    Dictionary { items: u64, encoding: Vec<u8> },
}

impl Stored {
    fn decode<R>(
        &self,
        bytes: &ByteBuffer,
        field: &Field,
        session: &VortexSession,
    ) -> VortexResult<Step<ArrayRef, R>> {
        let bytes = resident(
            bytes.clone().into_bytes(),
            bytes.backing_capacity(),
            session,
        );
        let (block, len) = match self {
            Self::Constant => (crate::constant::stored(bytes)?, 1),
            Self::Dictionary { items, encoding } => {
                let encoding =
                    CompressiveEncoding::decode(encoding.as_slice()).map_err(external)?;
                let block = DefaultDecompressionStrategy::default()
                    .create_block_decompressor(&encoding)
                    .map_err(external)?
                    .decompress(Some(LanceBuffer::from_bytes(bytes, 64)), *items)
                    .map_err(external)?;
                (block, usize::try_from(*items)?)
            }
        };
        let values = array(block, field, len, None, session)?;
        let weight =
            usize::try_from(values.nbytes()).vortex_expect("buffer fits the address space");
        Ok(Step::Ready(values, weight))
    }
}

impl Pages {
    pub(crate) fn stored(&self, span: Span, layout: Stored) -> Cell<ArrayRef> {
        let field = &self.field;
        // Extension imports, including those of children, can depend on host plugins.
        if field.extension_type_name().is_some() || field.data_type().is_nested() {
            let pages = self.clone();
            return Cell::read(Cell::bytes(span), move |bytes| {
                layout.decode(&bytes, &pages.field, &pages.session)
            });
        }
        let options = (layout, field.data_type().clone(), field.is_nullable());
        Cell::keyed_range_in(
            span,
            None,
            options,
            |bytes, (layout, ty, nullable), allocator| {
                let session = VortexSession::empty().with_allocator(allocator.clone());
                layout.decode(bytes, &Field::new("", ty.clone(), *nullable), &session)
            },
        )
    }

    /// Stored values can borrow their input from a coalesced read.
    pub(crate) fn resident(&self, bytes: &ByteBuffer) -> Bytes {
        resident(
            bytes.clone().into_bytes(),
            bytes.backing_capacity(),
            &self.session,
        )
    }
}

fn payload(bytes: LanceBuffer, session: &VortexSession) -> Bytes {
    let mut buffer = bytes.into_buffer();
    // A mini-block builder may reserve a whole page for a few rows.
    // Unique allocations can shrink in place. Shared slices cannot.
    buffer.shrink_to_fit();
    let capacity = buffer.capacity();
    resident(
        Bytes::from_owner(LanceBuffer::from(buffer)),
        capacity,
        session,
    )
}

fn data(
    block: DataBlock,
    dtype: &DataType,
    len: usize,
    nulls: Option<NullBuffer>,
    session: &VortexSession,
) -> VortexResult<ArrayData> {
    let buffer = |bytes| Buffer::from(payload(bytes, session));
    let array = ArrayData::builder(dtype.clone())
        .len(len)
        .nulls(nulls.clone())
        .align_buffers(true);
    let array = match (block, dtype) {
        // The position and size of a blob are packed into a required struct.
        (DataBlock::Struct(block), DataType::Struct(fields)) => {
            vortex_ensure!(
                block.children.len() == fields.len() && block.validity.is_none(),
                "invalid packed Lance descriptor"
            );
            let mut array = array;
            for (child, field) in block.children.into_iter().zip(fields) {
                array = array.add_child_data(data(child, field.data_type(), len, None, session)?);
            }
            array
        }
        (DataBlock::FixedSizeList(list), DataType::FixedSizeList(item, size)) => array
            .add_child_data(data(
                *list.child,
                item.data_type(),
                len * *size as usize,
                None,
                session,
            )?),
        // Only elements of vectors have their nulls with them.
        (DataBlock::AllNull(_), _) if nulls.is_none() => {
            return Ok(new_null_array(dtype, len).to_data());
        }
        (DataBlock::Nullable(values), _) if nulls.is_none() => {
            vortex_ensure!(
                8 * values.nulls.len() >= len,
                "Lance validity does not cover {len} values"
            );
            let nulls = NullBuffer::new(BooleanBuffer::new(buffer(values.nulls), 0, len));
            return data(*values.data, dtype, len, Some(nulls), session);
        }
        // Pages of large values are made of whole bytes.
        (DataBlock::FixedWidth(values), DataType::Boolean) if values.bits_per_value == 8 => {
            vortex_ensure!(
                values.data.len() >= len,
                "{} Lance booleans, not {len}",
                values.data.len()
            );
            array.add_buffer(BooleanBuffer::collect_bool(len, |i| values.data[i] != 0).into_inner())
        }
        (DataBlock::FixedWidth(values), _) => {
            let bits = match dtype {
                DataType::Boolean => Some(1),
                DataType::FixedSizeBinary(size) => Some(8 * *size as usize),
                dtype => dtype.primitive_width().map(|bytes| 8 * bytes),
            };
            vortex_ensure!(
                bits == Some(usize::try_from(values.bits_per_value)?),
                "Lance values of {} bits for {dtype}",
                values.bits_per_value
            );
            array.add_buffer(buffer(values.data))
        }
        (DataBlock::VariableWidth(values), _) => {
            let wide = matches!(dtype, DataType::LargeUtf8 | DataType::LargeBinary);
            vortex_ensure!(
                values.bits_per_offset == if wide { 64 } else { 32 },
                "{} bit offsets for {dtype}",
                values.bits_per_offset
            );
            array
                .add_buffer(buffer(values.offsets))
                .add_buffer(buffer(values.data))
        }
        (block, _) => vortex_bail!(
            "a Lance block of kind {} for {dtype} is not supported",
            block.name()
        ),
    };
    Ok(array.build()?)
}

/// Import the result of the Lance decompressor, including any buffers
/// allocated by Arrow while aligning its output.
pub(crate) fn array(
    block: DataBlock,
    field: &Field,
    len: usize,
    nulls: Option<NullBuffer>,
    session: &VortexSession,
) -> VortexResult<ArrayRef> {
    vortex_ensure!(
        nulls
            .as_ref()
            .is_none_or(|nulls| field.is_nullable() && nulls.len() == len),
        "{len} Lance values without that many levels"
    );
    let array = match block {
        DataBlock::AllNull(_) => new_null_array(field.data_type(), len),
        // Let the destination validate the offsets and UTF-8 together on the
        // original buffers. Vortex checks the contiguous byte span with SIMD.
        DataBlock::VariableWidth(values)
            if matches!(field.data_type(), DataType::Utf8 | DataType::LargeUtf8) =>
        {
            let wide = field.data_type() == &DataType::LargeUtf8;
            let width = if wide { 8 } else { 4 };
            vortex_ensure!(
                values.num_values == len as u64
                    && usize::from(values.bits_per_offset) == width * 8
                    && (len + 1).checked_mul(width) == Some(values.offsets.len()),
                "invalid Lance string offsets"
            );
            let offsets = ByteBuffer::from(payload(values.offsets, session));
            let offsets = if wide {
                TypedBuffer::<i64>::from_byte_buffer(offsets.aligned(Alignment::of::<i64>()))
                    .into_array()
            } else {
                TypedBuffer::<i32>::from_byte_buffer(offsets.aligned(Alignment::of::<i32>()))
                    .into_array()
            };
            let validity = vortex_arrow::convert::nulls(nulls.as_ref(), field.is_nullable())?;
            let strings = VarBinArray::try_new(
                offsets,
                ByteBuffer::from(payload(values.data, session)),
                DType::Utf8(validity.nullability()),
                validity,
                &mut session.create_execution_ctx(),
            )?;
            return Ok(strings.into_array());
        }
        block => {
            vortex_ensure!(
                block.num_values() == len as u64,
                "{} Lance values, not {len}",
                block.num_values()
            );
            make_array(data(block, field.data_type(), len, nulls, session)?)
        }
    };
    vortex_ensure!(
        field.is_nullable() || array.null_count() == 0,
        "null in a required Lance column"
    );
    session.arrow().from_arrow_array(array, field)
}

/// Preserve the decoded width of page indices.
pub(crate) fn coded(
    codes: DataBlock,
    len: usize,
    nulls: Option<NullBuffer>,
    keep: Mask,
    field: &Field,
    session: &VortexSession,
) -> VortexResult<ArrayRef> {
    let DataBlock::FixedWidth(FixedWidthDataBlock { bits_per_value, .. }) = &codes else {
        vortex_bail!("Lance dictionary indices that are not integers")
    };
    let dtype = match bits_per_value {
        8 => DataType::UInt8,
        16 => DataType::UInt16,
        32 => DataType::UInt32,
        64 => DataType::UInt64,
        bits => vortex_bail!("Lance dictionary indices of {bits} bits"),
    };
    let codes = array(
        codes,
        &Field::new("", dtype, field.is_nullable()),
        len,
        nulls,
        session,
    )?;
    if keep.all_true() {
        Ok(codes)
    } else {
        codes.filter(keep)
    }
}

#[test]
fn strings_reject_an_offset_splitting_a_codepoint() {
    let session = scandal::session::new_scan_session();
    let block = DataBlock::VariableWidth(VariableWidthBlock {
        data: LanceBuffer::from("é".as_bytes().to_vec()),
        offsets: LanceBuffer::from(
            [0i32, 1, 2]
                .into_iter()
                .flat_map(i32::to_le_bytes)
                .collect::<Vec<_>>(),
        ),
        bits_per_offset: 32,
        num_values: 2,
        block_info: Default::default(),
    });
    let field = Field::new("s", DataType::Utf8, false);
    assert!(array(block, &field, 2, None, &session).is_err());
}

#[test]
fn dictionary_selection_keeps_index_width() {
    let session = scandal::session::new_scan_session();
    for (bits, ptype) in [
        (8, PType::U8),
        (16, PType::U16),
        (32, PType::U32),
        (64, PType::U64),
    ] {
        let block = DataBlock::FixedWidth(FixedWidthDataBlock {
            data: LanceBuffer::from(vec![0u8; bits as usize / 4]),
            bits_per_value: bits,
            num_values: 2,
            block_info: Default::default(),
        });
        let field = Field::new("s", DataType::Utf8, true);
        let result = coded(
            block,
            2,
            None,
            Mask::from_iter([true, false]),
            &field,
            &session,
        )
        .unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result.dtype(), &DType::Primitive(ptype, true.into()));
    }
}

#[test]
fn nested_values_release_the_chunk_holding_their_levels() -> VortexResult<()> {
    let session = scandal::session::new_scan_session();
    let chunk = Bytes::from(vec![42u8; 65536]);
    let values = LanceBuffer::from_bytes(chunk.clone(), 1).slice_with_length(chunk.len() - 8, 8);
    let block = DataBlock::FixedWidth(FixedWidthDataBlock {
        data: values,
        bits_per_value: 8,
        num_values: 8,
        block_info: Default::default(),
    });
    let field = Field::new("item", DataType::UInt8, false);
    let result = array(block, &field, 8, None, &session)?;
    assert!(chunk.is_unique());
    assert_eq!(result.buffer_handles()[0].as_host().as_slice(), &[42; 8]);
    Ok(())
}
