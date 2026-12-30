//! A data page after the level streams. Parquet stores only present values.
//! Expand them into the element positions (including null struct slots) once.
use std::sync::Arc;
use vortex_error::VortexExpect;

use crate::chunk::uses_dictionary;
use crate::pages::PageValidity;
use crate::pages::array_reader::decode_payload;
use crate::pages::vortex_page::decode::{PageAccumulator, PageLayout};
use bytes::Bytes;
use parquet::basic::Encoding;
use parquet::schema::types::ColumnDescPtr;
use scandal::plan::{Bound, Codec, ColumnPlan as Plan, Opening, Run, Span, Step};
use vortex_array::IntoArray;
use vortex_array::arrays::ConstantArray;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, PType};
use vortex_array::scalar::Scalar;
use vortex_array::{ExecutionCtx, VortexSessionExecute};
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

use crate::dictionary::{CodeRun, Dictionary};

pub(super) struct Values {
    pub column: ColumnDescPtr,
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
    /// Each change of decoder starts an independently readable extent.
    pub fn plan(
        self: &Arc<Self>,
        pages: &[Payload],
        dict: Option<&Dictionary>,
    ) -> VortexResult<Arc<Plan>> {
        let mut parts = vec![];
        let layout = PageLayout::classify(
            self.column.physical_type(),
            self.column.type_length(),
            &self.dtype,
        );
        let kind = |p: &Payload| {
            (
                uses_dictionary(p.encoding),
                layout.is_some() && p.encoding == Encoding::PLAIN,
            )
        };
        for run in pages.chunk_by(|a, b| kind(a) == kind(b)) {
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
            let (codes, plain) = kind(&run[0]);
            if !codes && !plain {
                for page in run {
                    let values = Arc::clone(self);
                    let page = page.clone();
                    parts.push(Arc::new(Plan::array(
                        page.validity.logical_len() as u64,
                        self.dtype.clone(),
                        Vec::<Span>::new(),
                        move |_| values.fallback(&page),
                    )));
                }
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

    fn fallback(&self, page: &Payload) -> VortexResult<vortex_array::ArrayRef> {
        if page.validity.present_count() == 0 {
            return Ok(ConstantArray::new(
                Scalar::default_value(&self.dtype),
                page.validity.logical_len(),
            )
            .into_array());
        }
        let array = decode_payload(
            &self.column,
            &self.dtype,
            page.encoding,
            page.data()?,
            &page.validity,
        )?;
        scandal::session::import_array(array, &self.session.create_execution_ctx())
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
        let n = run.selected();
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
            let mut out = CodeRun::new(n, run.projected() && !hidden, ctx.allocator());
            for p in run.iter() {
                let v = &self.pages[p.opened.0];
                out.append(
                    p.opened.1.clone(),
                    &v.validity,
                    usize::try_from(p.rows.start)?,
                    p.mask,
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
