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
use scandal_next::plan::{Bound, Codec, ColumnPlan as Plan, Opening, Run, Span, Step};
use scandal_parquet::chunk::uses_dictionary;
use scandal_parquet::pages::PageValidity;
use scandal_parquet::pages::vortex_page::decode::{PageAccumulator, PageLayout};
use scandal_parquet::shredded_pack::import_arrow_to_vortex;
use vortex_array::ExecutionCtx;
use vortex_array::IntoArray;
use vortex_array::arrays::{ChunkedArray, ConstantArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, PType};
use vortex_array::scalar::Scalar;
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
    pub inflate: Option<Arc<dyn Fn() -> VortexResult<Bytes> + Send + Sync>>,
    pub validity: PageValidity,
}

impl Payload {
    fn data(&self) -> VortexResult<Bytes> {
        self.inflate
            .as_ref()
            .map_or_else(|| Ok(self.bytes.clone()), |read| read())
    }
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
            let codes = uses_dictionary(run[0].encoding);
            let layout = PageLayout::classify(
                self.column.physical_type(),
                self.column.type_length(),
                &self.dtype,
            );
            if !codes && (layout.is_none() || run.iter().any(|p| p.encoding != Encoding::PLAIN)) {
                let values = Arc::clone(self);
                let pages = run.to_vec();
                parts.push(Arc::new(Plan::array(
                    rows as u64,
                    self.dtype.clone(),
                    Vec::<Span>::new(),
                    move |_| values.fallback(&pages),
                )));
                continue;
            }
            let dtype = if codes {
                DType::Primitive(PType::U32, self.dtype.nullability())
            } else {
                self.dtype.clone()
            };
            let codec = Arc::new(Selected {
                pages: run.to_vec(),
                dtype: dtype.clone(),
                layout: if codes { None } else { layout },
            });
            let leaves = run
                .iter()
                .enumerate()
                .map(|(i, page)| {
                    Ok(Arc::new(Plan::leaf(
                        page.validity.logical_len() as u64,
                        codec.leaf(u32::try_from(i)?, vec![]),
                    )))
                })
                .collect::<VortexResult<Vec<_>>>()?;
            let values = if leaves.len() == 1 {
                Arc::clone(&leaves[0])
            } else {
                Arc::new(Plan::concat(dtype, leaves)?)
            };
            parts.push(if codes {
                let dict = dict.ok_or_else(|| vortex_err!("missing element dictionary"))?;
                Arc::new(Plan::dict(values, Arc::clone(&dict.values))?)
            } else {
                values
            });
        }
        if parts.len() == 1 {
            return Ok(parts.pop().vortex_expect("one part"));
        }
        Ok(Arc::new(Plan::concat(self.dtype.clone(), parts)?))
    }

    fn fallback(&self, pages: &[Payload]) -> VortexResult<vortex_array::ArrayRef> {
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
            let dense = self.decode(p.encoding, p.data()?, n)?;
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

// The level reader has already opened these pages. Keep the page boundaries so
// the scan can map surviving parents to element masks before decoding values.
struct Selected {
    pages: Vec<Payload>,
    dtype: DType,
    layout: Option<PageLayout>,
}

impl Codec for Selected {
    type Inputs = Vec<Span>;
    type Opened = (usize, Bytes);
    fn dtype(&self) -> DType {
        self.dtype.clone()
    }
    fn open(&self, part: u32, _: Bound<'_, Self::Inputs>) -> VortexResult<Opening<Self>> {
        let i = part as usize;
        let bytes = self.pages[i].data()?;
        let weight = if self.pages[i].inflate.is_some() {
            bytes.len()
        } else {
            0
        };
        Ok(Step::Ready((i, bytes), weight))
    }
    fn decode(
        &self,
        run: Run<'_, Self::Opened>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<vortex_array::ArrayRef> {
        let n = run.iter().map(|p| p.mask.true_count()).sum();
        // A required child under a null ancestor needs a legal placeholder.
        let hidden = !self.dtype.is_nullable()
            && run
                .iter()
                .any(|p| !self.pages[p.opened.0].validity.is_all_present());
        let dtype = if hidden {
            self.dtype.as_nullable()
        } else {
            self.dtype.clone()
        };
        let array = if let Some(layout) = self.layout {
            let mut out = PageAccumulator::new(layout, n, ctx.allocator());
            for p in run.iter() {
                let v = &self.pages[p.opened.0];
                out.append_page(
                    &p.opened.1,
                    v.encoding,
                    v.validity.logical_len(),
                    &v.validity,
                    None,
                    usize::try_from(p.rows.start)?,
                    p.mask.len(),
                    (!p.mask.all_true()).then_some(&p.mask),
                )?;
            }
            out.finish(&dtype, None)?
        } else {
            let mut out = Codes::new(n, ctx.allocator());
            for p in run.iter() {
                let v = &self.pages[p.opened.0];
                out.append(
                    &p.opened.1,
                    &v.validity,
                    usize::try_from(p.rows.start)?,
                    p.mask.len(),
                    (!p.mask.all_true()).then_some(&p.mask),
                )?;
            }
            out.finish(&dtype)?
        };
        if hidden {
            array.fill_null(Scalar::default_value(&self.dtype))
        } else {
            Ok(array)
        }
    }
}
