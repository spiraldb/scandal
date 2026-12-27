//! A data page after the level streams. Parquet stores only present values.
//! Expand them into the element positions (including null struct slots) once.
use std::sync::Arc;
use vortex_error::VortexExpect;

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Float32Array, Float64Array, Int32Array, Int64Array,
    UInt32Array,
};
use arrow_cast::cast;
use arrow_schema::FieldRef;
use arrow_select::take::take;
use bytes::Bytes;
use parquet::basic::{Encoding, Type};
use parquet::data_type::{
    BoolType, ByteArrayType, DataType, DoubleType, FloatType, Int32Type, Int64Type,
};
use parquet::decoding::get_decoder;
use parquet::schema::types::ColumnDescPtr;
use scandal_next::plan::{ColumnPlan as Plan, Span};
use scandal_parquet::chunk::uses_dictionary;
use scandal_parquet::pages::PageValidity;
use scandal_parquet::pages::vortex_page::decode::{PageAccumulator, PageLayout};
use scandal_parquet::shredded_pack::import_arrow_to_vortex;
use vortex_array::IntoArray;
use vortex_array::arrays::{ChunkedArray, ConstantArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, PType};
use vortex_array::scalar::Scalar;
use vortex_buffer::BufferAllocatorRef;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use crate::dictionary::{Codes, Dictionary};

pub(super) struct Values {
    pub column: ColumnDescPtr,
    pub field: FieldRef,
    pub dtype: DType,
    pub session: VortexSession,
}

/// Payload ranges borrow the decompressed pages held by the level recipe.
#[derive(Clone)]
pub(super) struct Payload {
    pub encoding: Encoding,
    pub bytes: Bytes,
    pub validity: PageValidity,
}

impl Values {
    /// A window without an index can span many consecutive data pages.
    /// Dictionary fallback is the only boundary that changes the shape.
    pub fn plan(
        self: &Arc<Self>,
        pages: &[Payload],
        dict: Option<&Dictionary>,
    ) -> VortexResult<Arc<Plan>> {
        let mut parts = vec![];
        for run in pages.chunk_by(|a, b| uses_dictionary(a.encoding) == uses_dictionary(b.encoding))
        {
            let rows = run.iter().map(|p| p.validity.logical_len()).sum::<usize>();
            let count = run
                .iter()
                .map(|p| p.validity.present_count())
                .sum::<usize>();
            if count == 0 {
                parts.push(Plan::resident(
                    ConstantArray::new(Scalar::default_value(&self.dtype), rows).into_array(),
                ));
                continue;
            }
            let pages = run.to_vec();
            let plan = if uses_dictionary(pages[0].encoding) {
                let dict = dict.ok_or_else(|| vortex_err!("missing element dictionary"))?;
                let dtype = DType::Primitive(PType::U32, self.dtype.nullability());
                let codes =
                    Plan::array(rows as u64, dtype.clone(), Vec::<Span>::new(), move |_| {
                        let mut out = Codes::new(rows, BufferAllocatorRef::static_ref());
                        for p in &pages {
                            out.append(&p.bytes, &p.validity, 0, p.validity.logical_len(), None)?;
                        }
                        // A required child hidden by a null struct can use any legal index.
                        if !dtype.is_nullable() && count < rows {
                            return out.finish(&dtype.as_nullable())?.fill_null(0u32);
                        }
                        out.finish(&dtype)
                    });
                Plan::dict(Arc::new(codes), Arc::clone(&dict.values))?
            } else {
                let values = Arc::clone(self);
                Plan::array(
                    rows as u64,
                    self.dtype.clone(),
                    Vec::<Span>::new(),
                    move |_| values.plain(&pages, rows, count),
                )
            };
            parts.push(Arc::new(plan));
        }
        if parts.len() == 1 {
            return Ok(parts.pop().vortex_expect("one part"));
        }
        Ok(Arc::new(Plan::concat(self.dtype.clone(), parts)?))
    }

    fn plain(
        &self,
        pages: &[Payload],
        rows: usize,
        count: usize,
    ) -> VortexResult<vortex_array::ArrayRef> {
        if pages.iter().all(|p| p.encoding == Encoding::PLAIN)
            && let Some(layout) = PageLayout::classify(
                self.column.physical_type(),
                self.column.type_length(),
                &self.dtype,
            )
        {
            let mut out = PageAccumulator::new(layout, rows, BufferAllocatorRef::static_ref());
            for p in pages {
                let len = p.validity.logical_len();
                out.append_page(&p.bytes, p.encoding, len, &p.validity, None, 0, len, None)?;
            }
            if !self.dtype.is_nullable() && count < rows {
                return out
                    .finish(&self.dtype.as_nullable(), None)?
                    .fill_null(Scalar::default_value(&self.dtype));
            }
            return out.finish(&self.dtype, None);
        }
        let mut arrays = vec![];
        for p in pages {
            let n = p.validity.present_count();
            if n == 0 {
                arrays.push(
                    ConstantArray::new(
                        Scalar::default_value(&self.dtype),
                        p.validity.logical_len(),
                    )
                    .into_array(),
                );
                continue;
            }
            let dense = self.decode(p.encoding, p.bytes.clone(), n)?;
            let dense = cast(&dense, self.field.data_type())?;
            let array = if let PageValidity::Nullable { valid, .. } = &p.validity {
                let mut at = 0;
                let indices = UInt32Array::from_iter(valid.iter().map(|present| {
                    if present {
                        at += 1;
                        Some(at - 1)
                    } else {
                        (!self.dtype.is_nullable()).then_some(0)
                    }
                }));
                take(&dense, &indices, None)?
            } else {
                dense
            };
            arrays.push(import_arrow_to_vortex(
                array,
                &self.field,
                &self.dtype,
                &self.session,
            )?);
        }
        Ok(ChunkedArray::try_new(arrays, self.dtype.clone())?.into_array())
    }

    fn decode(&self, encoding: Encoding, bytes: Bytes, count: usize) -> VortexResult<ArrayRef> {
        fn dense<T: DataType>(
            col: &ColumnDescPtr,
            encoding: Encoding,
            bytes: Bytes,
            n: usize,
        ) -> VortexResult<Vec<T::T>> {
            let mut decoder =
                get_decoder::<T>(Arc::clone(col), encoding).map_err(|e| vortex_err!("{e}"))?;
            decoder.set_data(bytes, n).map_err(|e| vortex_err!("{e}"))?;
            let mut out = vec![T::T::default(); n];
            vortex_ensure!(
                decoder.get(&mut out).map_err(|e| vortex_err!("{e}"))? == n,
                "short nested payload"
            );
            Ok(out)
        }
        let col = &self.column;
        Ok(match col.physical_type() {
            Type::INT32 => Arc::new(Int32Array::from(dense::<Int32Type>(
                col, encoding, bytes, count,
            )?)),
            Type::INT64 => Arc::new(Int64Array::from(dense::<Int64Type>(
                col, encoding, bytes, count,
            )?)),
            Type::FLOAT => Arc::new(Float32Array::from(dense::<FloatType>(
                col, encoding, bytes, count,
            )?)),
            Type::DOUBLE => Arc::new(Float64Array::from(dense::<DoubleType>(
                col, encoding, bytes, count,
            )?)),
            Type::BOOLEAN => Arc::new(BooleanArray::from(dense::<BoolType>(
                col, encoding, bytes, count,
            )?)),
            Type::BYTE_ARRAY => {
                let values = dense::<ByteArrayType>(col, encoding, bytes, count)?;
                Arc::new(BinaryArray::from_iter_values(
                    values.iter().map(|v| v.data()),
                ))
            }
            ty => vortex_bail!("unsupported nested payload {ty}"),
        })
    }
}
