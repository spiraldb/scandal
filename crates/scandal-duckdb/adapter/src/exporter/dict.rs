// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::marker::PhantomData;
use std::sync::Arc;

use num_traits::AsPrimitive;
use vortex::array::Canonical;
use vortex::array::ExecutionCtx;
use vortex::array::IntoArray;
use vortex::array::arrays::Constant;
use vortex::array::arrays::ConstantArray;
use vortex::array::arrays::DictArray;
use vortex::array::arrays::PrimitiveArray;
use vortex::array::arrays::dict::DictArraySlotsExt;
use vortex::array::match_each_integer_ptype;
use vortex::dtype::IntegerPType;
use vortex::error::VortexResult;
use vortex::error::vortex_ensure;
use vortex::mask::{Mask, MaskValues};

use crate::duckdb::ReusableDict;
use crate::duckdb::SelectionVector;
use crate::duckdb::VectorRef;
use crate::exporter::ColumnExporter;
use crate::exporter::DictionaryParts;
use crate::exporter::all_invalid;
use crate::exporter::cache::ConversionCache;
use crate::exporter::constant;
use crate::exporter::new_array_exporter;

struct DictExporter<I: IntegerPType> {
    // Store the dictionary values once and export the same dictionary with each codes chunk.
    values: Arc<ReusableDict>,
    nulls: Option<(Arc<MaskValues>, u32)>,
    values_len: usize,
    codes: PrimitiveArray,
    codes_type: PhantomData<I>,
}

pub(crate) fn new_exporter_with_flatten(
    array: &DictArray,
    cache: &ConversionCache,
    ctx: &mut ExecutionCtx,
    // Whether to return a duckdb flat vector or not.
    mut flatten: bool,
) -> VortexResult<Box<dyn ColumnExporter>> {
    // Grab the cache dictionary values.
    let values = array.values();
    let codes = array.codes();
    let codes_len = codes.len();

    let validity = codes.validity()?;
    if let Some(constant) = values.as_opt::<Constant>() {
        return constant::new_exporter_with_validity(
            ConstantArray::new(constant.scalar().clone(), codes_len),
            validity,
            cache,
            ctx,
        );
    }

    if values.dtype().is_struct() {
        // DuckDB does not support dictionary-encoded struct vectors.
        flatten = true;
    }

    let nulls = match validity.execute_mask(codes_len, ctx)? {
        Mask::AllTrue(_) => None,
        Mask::AllFalse(_) => return Ok(all_invalid::new_exporter()),
        Mask::Values(mask) => match u32::try_from(values.len()) {
            Ok(slot) => Some((mask, slot)),
            Err(_) => {
                flatten = true;
                None
            }
        },
    };

    // A filtered chunk can keep far fewer rows than its dictionary has values. Exporting the whole
    // dictionary then decodes values no row uses, so take the used values instead, unless an
    // earlier export of the same values already paid for them.
    if codes_len < values.len() && !cache.has_values(values, nulls.is_some()) {
        return new_array_exporter(
            array
                .clone()
                .into_array()
                .execute::<Canonical>(ctx)?
                .into_array(),
            cache,
            ctx,
        );
    }

    if flatten {
        let canonical = cache.canonical(values.clone(), ctx)?;
        return new_array_exporter(
            DictArray::new(codes.clone(), canonical.into_array())
                .into_array()
                .execute::<Canonical>(ctx)?
                .into_array(),
            cache,
            ctx,
        );
    }

    let reusable_dict = if let Some(cached) = cache.get_dictionary(values, nulls.is_some()) {
        cached
    } else {
        // Avoid building a dictionary when every code resolves to NULL.
        if !values.is_empty()
            && values.dtype().is_nullable()
            && values
                .validity()?
                .execute_mask(values.len(), ctx)?
                .all_false()
        {
            return Ok(all_invalid::new_exporter());
        }
        cache.dictionary(values.clone(), ctx, nulls.is_some())?
    };

    let codes = codes.clone().execute::<PrimitiveArray>(ctx)?;
    let values_len = values.len();

    match_each_integer_ptype!(codes.ptype(), |I| {
        Ok(Box::new(DictExporter {
            values: reusable_dict,
            nulls,
            values_len,
            codes,
            codes_type: PhantomData::<I>,
        }))
    })
}

impl<I: IntegerPType + AsPrimitive<u32>> DictionaryParts for DictExporter<I> {
    fn values(&self) -> &ReusableDict {
        &self.values
    }

    fn write_codes(&self, offset: usize, codes: &mut [u32]) -> VortexResult<()> {
        let src = &self.codes.as_slice::<I>()[offset..offset + codes.len()];

        // Copy and reduce in the code width so narrow selections vectorize.
        let mut largest = I::zero();
        let mut negative = false;
        for (dst, &code) in codes.iter_mut().zip(src) {
            largest = largest.max(code);
            negative |= code < I::zero();
            *dst = code.as_();
        }
        let mut max_code = largest.to_usize().unwrap_or(usize::MAX);
        if let Some((valid, slot)) = &self.nulls {
            // A null may hide an arbitrary code. Only recheck individual
            // values when the bulk check could have seen such a code.
            if negative || max_code >= self.values_len {
                max_code = src
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| valid.value(offset + i))
                    .map(|(_, code)| code.to_usize().unwrap_or(usize::MAX))
                    .max()
                    .unwrap_or_default();
            }
            let bits = valid.bit_buffer().slice(offset..offset + codes.len());
            for (word, dst) in bits.chunks().iter_padded().zip(codes.chunks_mut(64)) {
                let mut holes = !word;
                while (holes.trailing_zeros() as usize) < dst.len() {
                    dst[holes.trailing_zeros() as usize] = *slot;
                    holes &= holes - 1;
                }
            }
        } else {
            vortex_ensure!(!negative, "Negative dictionary code");
        }

        // DuckDB does not check the selection vector of a dictionary vector, so every code must
        // be in bounds of the values and fit in a u32.
        vortex_ensure!(
            codes.is_empty() || (max_code < self.values_len && u32::try_from(max_code).is_ok()),
            "Dictionary code {max_code} out of bounds for {} values",
            self.values_len
        );

        Ok(())
    }
}

impl<I: IntegerPType + AsPrimitive<u32>> ColumnExporter for DictExporter<I> {
    fn as_dictionary(&self) -> Option<&dyn DictionaryParts> {
        Some(self)
    }

    fn export(
        &self,
        offset: usize,
        len: usize,
        vector: &mut VectorRef,
        _ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        let mut sel_vec = SelectionVector::with_capacity(len);
        // SAFETY: the selection vector has capacity for `len` entries, and all of them are written.
        self.write_codes(offset, unsafe { sel_vec.as_slice_mut(len) })?;

        vector.reuse_dictionary(&self.values, &sel_vec, len)?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use vortex::VortexSessionDefault;
    use vortex::array::IntoArray;
    use vortex::array::VortexSessionExecute;
    use vortex::array::arrays::ConstantArray;
    use vortex::array::arrays::DictArray;
    use vortex::array::arrays::PrimitiveArray;
    use vortex::array::arrays::StructArray;
    use vortex::array::arrays::VarBinViewArray;
    use vortex::array::validity::Validity;
    use vortex::buffer::Buffer;
    use vortex::buffer::buffer;
    use vortex::error::VortexResult;
    use vortex::mask::Mask;
    use vortex::session::VortexSession;

    use crate::SESSION;
    use crate::cpp;
    use crate::duckdb::DataChunk;
    use crate::duckdb::LogicalType;
    use crate::exporter::ArrayExporter;
    use crate::exporter::ColumnExporter;
    use crate::exporter::ConversionCache;
    use crate::exporter::dict::new_exporter_with_flatten;
    use crate::exporter::new_array_exporter;

    pub(crate) fn new_exporter(
        array: &DictArray,
        cache: &ConversionCache,
    ) -> VortexResult<Box<dyn ColumnExporter>> {
        new_exporter_with_flatten(array, cache, &mut SESSION.create_execution_ctx(), false)
    }

    #[test]
    fn selections_on_different_columns_reuse_one_dictionary() -> VortexResult<()> {
        let cache = ConversionCache::default();
        let mut ctx = SESSION.create_execution_ctx();
        let values = buffer![13i64, 27].into_array();
        let a = values
            .take(buffer![0u8, 1, 0, 1].into_array())?
            .slice(1..4)?;
        let b = values
            .take(buffer![1u16, 0, 1, 0].into_array())?
            .filter(Mask::from_iter([true, false, true, true]))?;
        let a = new_array_exporter(a, &cache, &mut ctx)?;
        let b = new_array_exporter(b, &cache, &mut ctx)?;
        let (a, b) = (a.as_dictionary().unwrap(), b.as_dictionary().unwrap());
        assert!(std::ptr::eq(a.values(), b.values()));
        let mut codes = [0; 3];
        a.write_codes(0, &mut codes)?;
        assert_eq!(codes, [1, 0, 1]);
        b.write_codes(0, &mut codes)?;
        assert_eq!(codes, [1, 1, 0]);
        Ok(())
    }

    #[test]
    fn nullable_codes_across_word_and_chunk_boundaries() -> VortexResult<()> {
        for seed in 0..2000usize {
            let offset = seed % 64;
            let len = seed % 193 + 1;
            let input = (0..offset + len + 3)
                .map(|i| (!(i + seed).is_multiple_of(seed % 17 + 2)).then_some([0u32, 1, 2][i % 3]))
                .collect::<Vec<_>>();
            let arr = DictArray::try_new(
                PrimitiveArray::from_option_iter(input.iter().copied()).into_array(),
                buffer![10i32, 20, 30].into_array(),
            )?;
            let exporter = new_exporter(&arr, &ConversionCache::default())?;
            let mut result = vec![0; len];
            exporter
                .as_dictionary()
                .unwrap()
                .write_codes(offset, &mut result)?;
            for (value, code) in result.iter().zip(&input[offset..]) {
                assert_eq!(*value, code.unwrap_or(3));
            }
        }
        Ok(())
    }

    #[test]
    fn negative_code_is_rejected_even_with_a_valid_maximum() -> VortexResult<()> {
        // SAFETY: deliberately corrupt codes to test validation before DuckDB sees them.
        let arr = unsafe {
            DictArray::new_unchecked(
                buffer![1i16, -1, 0].into_array(),
                buffer![10i32, 20].into_array(),
            )
        };
        let exporter = new_exporter(&arr, &ConversionCache::default())?;
        let dict = exporter.as_dictionary().unwrap();
        let mut codes = [0; 3];
        assert!(dict.write_codes(0, &mut codes).is_err());
        Ok(())
    }

    #[test]
    fn test_out_of_bounds_codes_fail() -> VortexResult<()> {
        // SAFETY: The code 5 is out of bounds on purpose, because the exporter must reject it.
        let arr = unsafe {
            DictArray::new_unchecked(
                buffer![0u32, 5].into_array(),
                buffer![10i32, 20].into_array(),
            )
        };

        let mut chunk = DataChunk::new([LogicalType::new(cpp::duckdb_type::DUCKDB_TYPE_INTEGER)]);
        let result = new_exporter(&arr, &ConversionCache::default())?.export(
            0,
            2,
            chunk.get_vector_mut(0),
            &mut SESSION.create_execution_ctx(),
        );

        assert!(result.is_err_and(|err| err.to_string().contains("out of bounds for 2 values")));
        Ok(())
    }

    #[test]
    fn test_constant_dict() -> VortexResult<()> {
        let arr = DictArray::new(
            PrimitiveArray::from_option_iter([None, Some(0u32)]).into_array(),
            ConstantArray::new(10, 1).into_array(),
        );

        let mut chunk = DataChunk::new([LogicalType::new(cpp::duckdb_type::DUCKDB_TYPE_INTEGER)]);

        new_exporter(&arr, &ConversionCache::default())?.export(
            0,
            2,
            chunk.get_vector_mut(0),
            &mut SESSION.create_execution_ctx(),
        )?;
        chunk.set_len(2);

        assert_eq!(
            String::try_from(&*chunk)?,
            r#"Chunk - [1 Columns]
- FLAT INTEGER: 2 = [ NULL, 10]
"#
        );

        Ok(())
    }

    #[test]
    fn nested_constant_dictionary_supports_nonzero_outer_codes() -> VortexResult<()> {
        let inner = DictArray::try_new(
            buffer![0u32, 0, 0].into_array(),
            ConstantArray::new(42i32, 1).into_array(),
        )?;
        let outer = DictArray::try_new(buffer![2u32, 1, 2].into_array(), inner.into_array())?;
        let cache = ConversionCache::default();
        let mut chunk = DataChunk::new([LogicalType::int32()]);
        let exporter = new_exporter(&outer, &cache)?;
        let mut values = exporter.as_dictionary().unwrap().values().clone();
        chunk.get_vector_mut(0).reference(values.vector());
        chunk.set_len(3);
        assert!(String::try_from(&*chunk)?.contains("FLAT INTEGER: 3 = [ 42, 42, 42]"));
        chunk.reset();
        exporter.export(
            0,
            3,
            chunk.get_vector_mut(0),
            &mut SESSION.create_execution_ctx(),
        )?;
        chunk.set_len(3);
        chunk.get_vector_mut(0).flatten();
        assert!(String::try_from(&*chunk)?.contains("FLAT INTEGER: 3 = [ 42, 42, 42]"));
        Ok(())
    }

    #[test]
    fn test_constant_dict_null() -> VortexResult<()> {
        let arr = DictArray::new(
            PrimitiveArray::from_option_iter([None::<u32>, None]).into_array(),
            ConstantArray::new(10, 1).into_array(),
        );

        let mut chunk = DataChunk::new([LogicalType::new(cpp::duckdb_type::DUCKDB_TYPE_INTEGER)]);

        let mut ctx = VortexSession::default().create_execution_ctx();
        new_exporter_with_flatten(&arr, &ConversionCache::default(), &mut ctx, false)?.export(
            0,
            2,
            chunk.get_vector_mut(0),
            &mut ctx,
        )?;
        chunk.set_len(2);

        assert_eq!(
            String::try_from(&*chunk)?,
            r#"Chunk - [1 Columns]
- CONSTANT INTEGER: 2 = [ NULL]
"#
        );

        Ok(())
    }

    #[test]
    fn mixed_codes_over_null_values_never_cache_a_constant_dictionary() -> VortexResult<()> {
        let arr = DictArray::try_new(
            PrimitiveArray::from_option_iter([Some(0u8), None, Some(1)]).into_array(),
            PrimitiveArray::from_option_iter([None::<i32>, None]).into_array(),
        )?;
        let cache = ConversionCache::default();
        let mut chunk = DataChunk::new([LogicalType::int32()]);
        new_exporter(&arr, &cache)?.export(
            0,
            3,
            chunk.get_vector_mut(0),
            &mut SESSION.create_execution_ctx(),
        )?;
        chunk.set_len(3);
        assert!(!cache.has_dictionaries());
        assert!(String::try_from(&*chunk)?.contains("CONSTANT INTEGER: 3 = [ NULL]"));
        Ok(())
    }

    #[test]
    fn test_nullable_dict_with_encoded_codes() -> VortexResult<()> {
        let codes = DictArray::try_new(
            buffer![2u8, 1, 0].into_array(),
            PrimitiveArray::from_option_iter([Some(1u32), Some(0), None]).into_array(),
        )?;
        let arr = DictArray::new(
            codes.into_array(),
            PrimitiveArray::from_option_iter([Some(10), None]).into_array(),
        );

        let mut flat_chunk =
            DataChunk::new([LogicalType::new(cpp::duckdb_type::DUCKDB_TYPE_INTEGER)]);
        let mut ctx = SESSION.create_execution_ctx();

        new_array_exporter(arr.into_array(), &ConversionCache::default(), &mut ctx)?.export(
            0,
            3,
            flat_chunk.get_vector_mut(0),
            &mut ctx,
        )?;
        flat_chunk.set_len(3);

        assert_eq!(
            String::try_from(&*flat_chunk)?,
            r#"Chunk - [1 Columns]
- DICTIONARY INTEGER: 3 = [ NULL, 10, NULL]
"#
        );

        Ok(())
    }

    #[test]
    fn sparse_dict_exports_only_used_values() -> VortexResult<()> {
        let values = VarBinViewArray::from_iter_str(["a", "b", "c", "d"]).into_array();
        let arr = DictArray::try_new(buffer![3u8, 1].into_array(), values)?;

        let mut chunk = DataChunk::new([LogicalType::varchar()]);
        let cache = ConversionCache::default();
        new_exporter(&arr, &cache)?.export(
            0,
            2,
            chunk.get_vector_mut(0),
            &mut SESSION.create_execution_ctx(),
        )?;
        chunk.set_len(2);

        assert_eq!(
            String::try_from(&*chunk)?,
            r#"Chunk - [1 Columns]
- FLAT VARCHAR: 2 = [ d, b]
"#
        );
        assert!(!cache.has_dictionaries());

        Ok(())
    }

    #[test]
    fn test_export_empty_dict() -> VortexResult<()> {
        let arr = DictArray::new(
            Buffer::<u32>::empty().into_array(),
            Buffer::<u32>::empty().into_array(),
        );

        let mut chunk = DataChunk::new([LogicalType::new(cpp::duckdb_type::DUCKDB_TYPE_INTEGER)]);

        new_exporter(&arr, &ConversionCache::default())?.export(
            0,
            0,
            chunk.get_vector_mut(0),
            &mut SESSION.create_execution_ctx(),
        )?;
        chunk.set_len(0);

        assert_eq!(
            String::try_from(&*chunk)?,
            r#"Chunk - [1 Columns]
- DICTIONARY INTEGER: 0 = [ ]
"#
        );

        Ok(())
    }

    #[test]
    fn test_export_dict_of_struct() -> VortexResult<()> {
        let values = StructArray::try_new(
            ["a", "b"].into(),
            vec![
                PrimitiveArray::from_option_iter([Some(10i32), None]).into_array(),
                VarBinViewArray::from_iter_str(["x", "y"]).into_array(),
            ],
            2,
            Validity::NonNullable,
        )?
        .into_array();
        let arr = DictArray::try_new(buffer![0u32, 1, 0, 1].into_array(), values)?;
        let table = StructArray::from_fields(&[("s", arr.into_array())])?;

        let struct_type = LogicalType::struct_type(
            [LogicalType::int32(), LogicalType::varchar()],
            [c"a".to_owned(), c"b".to_owned()],
        )?;
        let mut chunk = DataChunk::new([struct_type]);
        let mut exporter = ArrayExporter::try_new(
            &table,
            &ConversionCache::default(),
            SESSION.create_execution_ctx(),
        )?;

        assert!(exporter.export(&mut chunk, None)?);
        assert_eq!(
            String::try_from(&*chunk)?,
            r#"Chunk - [1 Columns]
- FLAT STRUCT(a INTEGER, b VARCHAR): 4 = [ {'a': 10, 'b': x}, {'a': NULL, 'b': y}, {'a': 10, 'b': x}, {'a': NULL, 'b': y}]
"#
        );
        assert!(!exporter.export(&mut chunk, None)?);

        Ok(())
    }
}
