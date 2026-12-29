//! DuckDB `BinaryDeserializer` field-tagged object reader.

use vortex_error::vortex_err;

use super::reader::{Bookmark, MetaReadError, MetaReader, MetaResult};
use super::{
    DataBlockPointer, INVALID_BLOCK_ID, INVALID_INDEX, MESSAGE_TERMINATOR_FIELD_ID,
    MetaBlockPointer,
};

/// DuckDB TLV binary deserializer (`src/common/serializer/binary_deserializer.cpp` + `encoding_util.hpp`).
pub struct BinaryDeserializer<'r, 's> {
    reader: &'r mut MetaReader<'s>,
    peeked_field: Option<u16>,
}

impl<'r, 's> BinaryDeserializer<'r, 's> {
    /// Wraps a `MetaReader` in a `BinaryDeserializer`.
    #[must_use]
    pub const fn new(reader: &'r mut MetaReader<'s>) -> Self {
        Self {
            reader,
            peeked_field: None,
        }
    }

    pub(crate) fn bookmark(&self) -> MetaResult<Bookmark> {
        debug_assert!(self.peeked_field.is_none());
        self.reader.bookmark()
    }

    /// Peeks the next `u16` field tag without consuming it.
    pub fn peek_field(&mut self) -> MetaResult<u16> {
        if let Some(fid) = self.peeked_field {
            return Ok(fid);
        }
        let fid = self.reader.read_u16_raw_le()?;
        self.peeked_field = Some(fid);
        Ok(fid)
    }

    /// Consumes and returns the next `u16` field tag.
    pub fn next_field(&mut self) -> MetaResult<u16> {
        if let Some(fid) = self.peeked_field.take() {
            return Ok(fid);
        }
        self.reader.read_u16_raw_le()
    }

    /// Consumes `MESSAGE_TERMINATOR_FIELD_ID` (`0xFFFF`) at the end of an object.
    pub fn end_object(&mut self) -> MetaResult<()> {
        let fid = self.next_field()?;
        if fid != MESSAGE_TERMINATOR_FIELD_ID {
            return Err(MetaReadError::Corrupt(vortex_err!(
                "Expected DuckDB object terminator 0xFFFF, found field_id {fid}"
            )));
        }
        Ok(())
    }

    /// Expects and consumes a mandatory `expected_field_id`.
    pub fn expect_field(&mut self, expected_field_id: u16, name: &'static str) -> MetaResult<()> {
        let fid = self.next_field()?;
        if fid != expected_field_id {
            return Err(MetaReadError::Corrupt(vortex_err!(
                "Expected DuckDB field {expected_field_id} ({name}), got {fid}"
            )));
        }
        Ok(())
    }

    /// Consumes `field_id` if present next in the object, returning `true`.
    pub fn try_consume_field(&mut self, field_id: u16) -> MetaResult<bool> {
        if self.peek_field()? == field_id {
            self.peeked_field = None;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Reads a 1-byte boolean (`ReadBool`).
    #[inline]
    pub fn read_bool(&mut self) -> MetaResult<bool> {
        Ok(self.reader.read_u8_raw()? != 0)
    }

    /// Reads an unsigned LEB128 varint up to `max_bits` (`8`, `16`, `32`, `64`).
    pub fn read_varint_u64(&mut self, max_bits: u32) -> MetaResult<u64> {
        let mut result = 0u64;
        let mut shift = 0u32;
        loop {
            let byte = self.reader.read_u8_raw()?;
            if shift >= max_bits {
                return Err(MetaReadError::Corrupt(vortex_err!(
                    "Unsigned LEB128 overflow (max_bits={max_bits})"
                )));
            }
            result |= u64::from(byte & 0x7F) << shift;
            shift += 7;
            if (byte & 0x80) == 0 {
                return Ok(result);
            }
        }
    }

    /// Reads a signed two's-complement LEB128 integer (`EncodingUtil::DecodeSignedLEB128<T>`).
    pub fn read_varint_i64(&mut self, max_bits: u32) -> MetaResult<i64> {
        let mut result = 0u64;
        let mut shift = 0u32;
        let last_byte: u8;
        loop {
            let byte = self.reader.read_u8_raw()?;
            if shift >= max_bits {
                return Err(MetaReadError::Corrupt(vortex_err!(
                    "Signed LEB128 overflow (max_bits={max_bits})"
                )));
            }
            result |= u64::from(byte & 0x7F) << shift;
            shift += 7;
            if (byte & 0x80) == 0 {
                last_byte = byte;
                break;
            }
        }
        if shift < 64 && (last_byte & 0x40) != 0 {
            result |= (!0u64) << shift;
        }
        if max_bits < 64 {
            let sign_bit = 1u64 << (max_bits - 1);
            let mask = (1u64 << max_bits) - 1;
            result &= mask;
            if (result & sign_bit) != 0 {
                result |= !mask;
            }
        }
        Ok(i64::from_ne_bytes(result.to_ne_bytes()))
    }

    #[inline]
    pub fn read_u8(&mut self) -> MetaResult<u8> {
        let v = self.read_varint_u64(8)?;
        u8::try_from(v).map_err(|e| MetaReadError::Corrupt(vortex_err!("u8 varint overflow: {e}")))
    }

    #[inline]
    pub fn read_i8(&mut self) -> MetaResult<i8> {
        let v = self.read_varint_i64(8)?;
        i8::try_from(v).map_err(|e| MetaReadError::Corrupt(vortex_err!("i8 varint overflow: {e}")))
    }

    #[inline]
    pub fn read_u16(&mut self) -> MetaResult<u16> {
        let v = self.read_varint_u64(16)?;
        u16::try_from(v)
            .map_err(|e| MetaReadError::Corrupt(vortex_err!("u16 varint overflow: {e}")))
    }

    #[inline]
    pub fn read_i16(&mut self) -> MetaResult<i16> {
        let v = self.read_varint_i64(16)?;
        i16::try_from(v)
            .map_err(|e| MetaReadError::Corrupt(vortex_err!("i16 varint overflow: {e}")))
    }

    #[inline]
    pub fn read_u32(&mut self) -> MetaResult<u32> {
        let v = self.read_varint_u64(32)?;
        u32::try_from(v)
            .map_err(|e| MetaReadError::Corrupt(vortex_err!("u32 varint overflow: {e}")))
    }

    #[inline]
    pub fn read_i32(&mut self) -> MetaResult<i32> {
        let v = self.read_varint_i64(32)?;
        i32::try_from(v)
            .map_err(|e| MetaReadError::Corrupt(vortex_err!("i32 varint overflow: {e}")))
    }

    #[inline]
    pub fn read_u64(&mut self) -> MetaResult<u64> {
        self.read_varint_u64(64)
    }

    #[inline]
    pub fn read_i64(&mut self) -> MetaResult<i64> {
        self.read_varint_i64(64)
    }

    /// Reads a DuckDB `hugeint_t` (`upper: varint i64`, `lower: varint u64`).
    #[inline]
    pub fn read_i128(&mut self) -> MetaResult<i128> {
        let upper = self.read_i64()?;
        let lower = self.read_u64()?;
        Ok((i128::from(upper) << 64) | i128::from(lower))
    }

    /// Reads a DuckDB `uhugeint_t` (`upper: varint u64`, `lower: varint u64`).
    #[inline]
    pub fn read_u128(&mut self) -> MetaResult<u128> {
        let upper = self.read_u64()?;
        let lower = self.read_u64()?;
        Ok((u128::from(upper) << 64) | u128::from(lower))
    }

    #[inline]
    pub fn read_f32(&mut self) -> MetaResult<f32> {
        self.reader.read_f32_le()
    }

    #[inline]
    pub fn read_f64(&mut self) -> MetaResult<f64> {
        self.reader.read_f64_le()
    }

    /// Reads a length-prefixed UTF-8 string (`ReadString`).
    pub fn read_string(&mut self) -> MetaResult<String> {
        let bytes = self.read_bytes()?;
        String::from_utf8(bytes).map_err(|e| {
            MetaReadError::Corrupt(vortex_err!("Invalid UTF-8 string in DuckDB metadata: {e}"))
        })
    }

    /// Reads a length-prefixed byte vector (`ReadString` / `ReadDataPtr`).
    pub fn read_bytes(&mut self) -> MetaResult<Vec<u8>> {
        let len = usize::try_from(self.read_u64()?)
            .map_err(|e| MetaReadError::Corrupt(vortex_err!("Blob length overflow: {e}")))?;
        let mut buf = vec![0u8; len];
        self.reader.read_exact(&mut buf)?;
        Ok(buf)
    }

    /// Skips a length-prefixed byte blob / string without heap allocation.
    pub fn skip_bytes_blob(&mut self) -> MetaResult<()> {
        let len = usize::try_from(self.read_u64()?)
            .map_err(|e| MetaReadError::Corrupt(vortex_err!("Blob length overflow: {e}")))?;
        self.reader.skip_bytes(len)
    }

    /// Reads list count (`OnListBegin`).
    #[inline]
    pub fn read_list_len(&mut self) -> MetaResult<usize> {
        let n = self.read_u64()?;
        usize::try_from(n)
            .map_err(|e| MetaReadError::Corrupt(vortex_err!("List length overflow: {e}")))
    }

    /// Reads a `MetaBlockPointer` object (`100: block_pointer`, `101: offset`).
    pub fn read_meta_block_pointer(&mut self) -> MetaResult<MetaBlockPointer> {
        let mut bp = INVALID_INDEX;
        let mut off = 0u32;
        while self.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
            match self.next_field()? {
                100 => bp = self.read_u64()?,
                101 => off = self.read_u32()?,
                other => {
                    return Err(MetaReadError::Corrupt(vortex_err!(
                        "Unexpected field {other} in MetaBlockPointer"
                    )));
                }
            }
        }
        self.end_object()?;
        Ok(MetaBlockPointer::new(bp, off))
    }

    /// Reads a `BlockPointer` object (`100: block_id (i64)`, `101: offset (u32)`).
    pub fn read_data_block_pointer(&mut self) -> MetaResult<DataBlockPointer> {
        let mut block_id = INVALID_BLOCK_ID;
        let mut offset = 0u32;
        while self.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
            match self.next_field()? {
                100 => block_id = self.read_i64()?,
                101 => offset = self.read_u32()?,
                other => {
                    return Err(MetaReadError::Corrupt(vortex_err!(
                        "Unexpected field {other} in BlockPointer"
                    )));
                }
            }
        }
        self.end_object()?;
        Ok(DataBlockPointer { block_id, offset })
    }
}
