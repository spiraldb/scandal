//! A data page after the level streams. Parquet stores only present values.
//! Expand them into the element positions (including null struct slots) once.
use std::sync::Arc;

use crate::chunk::uses_dictionary;
use crate::pages::PageValidity;
use crate::pages::array_reader::decode_payload;
use crate::pages::vortex_page::PageValues;
use crate::pages::vortex_page::decode::{PageAccumulator, PageLayout};
use parquet::basic::Encoding;
use parquet::schema::types::ColumnDescPtr;
use scandal::plan::{Bound, Codec, ColumnPlan as Plan, Opening, Run, Span, Step};
use vortex_array::IntoArray;
use vortex_array::arrays::ConstantArray;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, PType};
use vortex_array::scalar::Scalar;
use vortex_array::{ExecutionCtx, VortexSessionExecute};
use vortex_buffer::ByteBuffer;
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
    pub bytes: ByteBuffer,
    pub inflate: Option<Arc<dyn Fn() -> VortexResult<ByteBuffer> + Send + Sync>>,
    pub validity: PageValidity,
}

impl Payload {
    fn data(&self) -> VortexResult<ByteBuffer> {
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
        let concat = |dtype, parts: Vec<Arc<Plan>>| match parts.as_slice() {
            [only] => Ok(Arc::clone(only)),
            _ => Plan::concat(dtype, parts).map(Arc::new),
        };
        for run in pages.chunk_by(|a, b| kind(a) == kind(b)) {
            let (codes, plain) = kind(&run[0]);
            if run.iter().all(|p| p.validity.present_count() == 0) {
                let rows = run.iter().map(|p| p.validity.logical_len()).sum();
                parts.push(Plan::resident(self.empty(rows)));
                continue;
            }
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
            let mut leaves = Vec::with_capacity(run.len());
            for (i, page) in run.iter().enumerate() {
                let leaf = codec.leaf(u32::try_from(i)?, vec![]);
                leaves.push(Arc::new(Plan::leaf(
                    page.validity.logical_len() as u64,
                    leaf,
                )));
            }
            let values = concat(dtype, leaves)?;
            parts.push(if codes {
                let dict = dict.ok_or_else(|| vortex_err!("missing element dictionary"))?;
                Arc::new(Plan::dict(values, Arc::clone(&dict.values))?)
            } else {
                values
            });
        }
        concat(self.dtype.clone(), parts)
    }

    fn empty(&self, rows: usize) -> vortex_array::ArrayRef {
        ConstantArray::new(Scalar::default_value(&self.dtype), rows).into_array()
    }

    fn fallback(&self, page: &Payload) -> VortexResult<vortex_array::ArrayRef> {
        if page.validity.present_count() == 0 {
            return Ok(self.empty(page.validity.logical_len()));
        }
        let array = decode_payload(
            &self.column,
            &self.dtype,
            page.encoding,
            PageValues {
                bytes: page.data()?,
                validity: page.validity.clone(),
                rows: 0..page.validity.logical_len(),
            },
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
    type Opened = (usize, ByteBuffer);
    fn dtype(&self) -> DType {
        self.dtype.clone()
    }
    fn open(&self, part: u32, _: Bound<'_, Self::Inputs>) -> VortexResult<Opening<Self>> {
        let i = part as usize;
        let bytes = self.pages[i].data()?;
        let weight = if self.pages[i].inflate.is_some() {
            bytes.backing_capacity()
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
        let page = |opened: &Self::Opened, start: u64, len: usize| -> VortexResult<PageValues> {
            let from = usize::try_from(start)?;
            Ok(PageValues {
                bytes: opened.1.clone(),
                validity: self.pages[opened.0].validity.clone(),
                rows: from..from + len,
            })
        };
        let array = if let Some(layout) = self.layout {
            let mut out = PageAccumulator::new(layout, n, ctx.allocator());
            for p in run.iter() {
                out.append_page(
                    &page(p.opened, p.rows.start, p.mask.len())?,
                    (!p.mask.all_true()).then_some(&p.mask),
                )?;
            }
            out.finish(&dtype)?
        } else {
            let mut out = CodeRun::new(n, ctx.allocator());
            for p in run.iter() {
                out.append(
                    &page(p.opened, p.rows.start, p.mask.len())?,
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
