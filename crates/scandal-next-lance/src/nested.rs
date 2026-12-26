//! Each physical path carries levels in leaf-to-root order. A struct shares
//! the first path's levels with its validity. A list's levels also establish
//! the independent element extent, without decompressing any element blocks.
use std::sync::Arc;

use lance_encoding::decoder::{ColumnInfo, PageEncoding};
use lance_encoding::format::EncodingUtils;
use lance_encoding::format::metadata::page_layout::Layout;
use lance_encoding::repdef::{CompositeRepDefUnraveler, RepDefUnraveler};
use scandal_next::fields::all_valid;
use scandal_next::plan::{Cell, ColumnPlan as Plan, Step};
use vortex_array::IntoArray;
use vortex_array::arrays::{BoolArray, PrimitiveArray};
use vortex_array::dtype::{DType, Nullability::NonNullable};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use crate::{constant, external, full_zip, mini_block};
use crate::page::Pages;

pub(crate) struct Parts {
    values: Arc<Plan>,
    parent: Arc<Plan>,
}

impl Parts {
    pub fn new(pages: &Pages, rows: u64, layers: &[i32], rep: Option<Vec<u16>>, def: Option<Vec<u16>>, values: Plan)
        -> VortexResult<Self> {
        let meanings: Arc<[_]> = layers.iter().copied().map(EncodingUtils::repdef_layer_to_def_interp).collect();
        vortex_ensure!(meanings.len() == 2, "expected two Lance layers, got {meanings:?}");
        let list = meanings[1].is_list();
        let items = values.rows();
        let levels = RepDefUnraveler::new(rep, def, meanings, items);
        let mut levels = CompositeRepDefUnraveler::new(vec![levels]);
        let mut flags = |n| -> VortexResult<_> {
            Ok(match levels.unravel_validity(n as usize).map_err(external)? {
                Some(bits) => Plan::resident(BoolArray::from_iter(bits.iter()).into_array()),
                None => all_valid(n),
            })
        };
        let valid = flags(items)?;
        let values = if pages.dtype.is_nullable() { Arc::new(Plan::nullable(Arc::new(values), valid)?) } else { Arc::new(values) };
        if !list {
            vortex_ensure!(items == rows, "Lance struct length mismatch");
            return Ok(Self { values, parent: flags(rows)? })
        }
        let (offsets, bits) = levels.unravel_offsets::<i64>().map_err(external)?;
        vortex_ensure!(offsets.len() as u64 == rows + 1 && offsets.last().copied() == Some(items as i64), "Lance list length mismatch");
        let offsets = Plan::resident(PrimitiveArray::from_iter(offsets.iter().copied()).into_array());
        let dtype = DType::List(Arc::new(pages.dtype.clone()), NonNullable);
        let lists = Plan::list(dtype, offsets, values, None)?;
        let parent = bits.map(|bits| Plan::resident(BoolArray::from_iter(bits.iter()).into_array())).unwrap_or_else(|| all_valid(rows));
        Ok(Self { values: Arc::new(lists), parent })
    }
}

impl Pages {
    pub fn nested(&self, column: &ColumnInfo, root: &DType)
        -> VortexResult<(Arc<Plan>, Option<Arc<Plan>>, Vec<Cell<Parts>>)> {
        let list = matches!(root, DType::List(..));
        let dtype = if list { root } else { &self.dtype };
        let mut shared = vec![];
        let mut flags = vec![];
        let mut children = vec![];
        for page in column.page_infos.iter() {
            let PageEncoding::Structural(layout) = &page.encoding else { vortex_bail!("expected structural Lance pages") };
            let parts = match layout.layout.as_ref().ok_or_else(|| vortex_err!("missing layout"))? {
                Layout::MiniBlockLayout(l) => mini_block::nested(self, page, l)?,
                Layout::ConstantLayout(l) => constant::nested(self, page, l)?,
                Layout::FullZipLayout(l) => full_zip::nested(self, page, l)?,
                _ => vortex_bail!("unsupported nested Lance encoding"),
            };
            let rows = page.num_rows;
            let nullable = root.is_nullable();
            if !list && nullable {
                let valid = Cell::read(parts.clone(), |part| Ok(Step::Ready(part.parent.clone(), 0)));
                flags.push(Arc::new(Plan::packed(rows, DType::Bool(NonNullable), valid)));
                shared.push(parts.clone());
            }
            let child = Cell::read(parts, move |part| {
                let plan = if list && nullable { Arc::new(Plan::nullable(part.values.clone(), part.parent.clone())?) } else { part.values.clone() };
                Ok(Step::Ready(plan, 0))
            });
            children.push(Arc::new(Plan::packed(rows, dtype.clone(), child)));
        }
        let flags = if flags.is_empty() { None } else { Some(Arc::new(Plan::concat(DType::Bool(NonNullable), flags)?)) };
        Ok((Arc::new(Plan::concat(dtype.clone(), children)?), flags, shared))
    }
}
