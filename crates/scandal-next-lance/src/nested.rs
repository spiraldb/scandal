//! Each physical path carries levels in leaf-to-root order. A struct shares
//! the first path's levels with its validity. A list's levels also establish
//! the independent element extent, without decompressing any element blocks.
use std::sync::Arc;
use vortex_error::VortexExpect;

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

use crate::page::Pages;
use crate::{constant, external, full_zip, mini_block};

type NestedPlan = (Arc<Plan>, Option<Arc<Plan>>, Vec<Cell<Parts>>);

pub(crate) struct Parts {
    values: Arc<Plan>,
    parent: Arc<Plan>,
}

impl Parts {
    pub fn visible(layers: &[i32]) -> u16 {
        lance_encoding::repdef::max_visible_level(
            &layers
                .iter()
                .copied()
                .map(EncodingUtils::repdef_layer_to_def_interp)
                .collect::<Vec<_>>(),
        )
    }

    pub fn new(
        pages: &Pages,
        rows: u64,
        layers: &[i32],
        rep: Option<Vec<u16>>,
        def: Option<Vec<u16>>,
        chunks: Vec<Plan>,
        dictionary: Option<Arc<Plan>>,
    ) -> VortexResult<Self> {
        let meanings: Arc<[_]> = layers
            .iter()
            .copied()
            .map(EncodingUtils::repdef_layer_to_def_interp)
            .collect();
        vortex_ensure!(
            meanings.len() == 2,
            "expected two Lance layers, got {meanings:?}"
        );
        let list = meanings[1].is_list();
        let items = chunks.iter().map(Plan::rows).sum();
        let levels = RepDefUnraveler::new(rep, def, meanings, items);
        let mut levels = CompositeRepDefUnraveler::new(vec![levels]);
        // Each mini-block has an independent value codec. Its flags describe
        // exactly those slots, including when the slots hold dictionary codes.
        let flags = levels
            .unravel_validity(usize::try_from(items)?)
            .map_err(external)?;
        let mut at = 0;
        let mut values = Vec::with_capacity(chunks.len());
        for chunk in chunks {
            let n = chunk.rows();
            let chunk = if pages.dtype.is_nullable() {
                let valid = match &flags {
                    Some(bits) => Plan::resident(
                        BoolArray::from_iter(bits.slice(at, usize::try_from(n)?).iter())
                            .into_array(),
                    ),
                    None => all_valid(n),
                };
                Plan::nullable(Arc::new(chunk), valid)?
            } else {
                chunk
            };
            values.push(Arc::new(chunk));
            at += usize::try_from(n)?;
        }
        let values = match values.len() {
            0 => Arc::new(Plan::concat(pages.dtype.clone(), values)?),
            1 => values.pop().vortex_expect("one value"),
            _ => Arc::new(Plan::concat(values[0].dtype().clone(), values)?),
        };
        let values = match dictionary.filter(|_| items != 0) {
            Some(table) => Arc::new(Plan::dict(values, table)?),
            None => values,
        };
        if !list {
            vortex_ensure!(items == rows, "Lance struct length mismatch");
            let parent = match levels
                .unravel_validity(usize::try_from(rows)?)
                .map_err(external)?
            {
                Some(bits) => Plan::resident(BoolArray::from_iter(bits.iter()).into_array()),
                None => all_valid(rows),
            };
            return Ok(Self { values, parent });
        }
        let (offsets, bits) = levels.unravel_offsets::<i64>().map_err(external)?;
        vortex_ensure!(
            offsets.len() as u64 == rows + 1 && offsets.last().copied() == Some(items as i64),
            "Lance list length mismatch"
        );
        let offsets =
            Plan::resident(PrimitiveArray::from_iter(offsets.iter().copied()).into_array());
        let dtype = DType::List(Arc::new(pages.dtype.clone()), NonNullable);
        let lists = Plan::list(dtype, offsets, values, None)?;
        let parent = bits
            .map(|bits| Plan::resident(BoolArray::from_iter(bits.iter()).into_array()))
            .unwrap_or_else(|| all_valid(rows));
        Ok(Self {
            values: Arc::new(lists),
            parent,
        })
    }
}

impl Pages {
    pub fn required(&self) -> Self {
        Self {
            dtype: self.dtype.as_nonnullable(),
            field: self.field.clone().with_nullable(false),
            ..self.clone()
        }
    }

    pub fn nested(&self, column: &ColumnInfo, root: &DType) -> VortexResult<NestedPlan> {
        let list = matches!(root, DType::List(..));
        let dtype = if list { root } else { &self.dtype };
        let mut shared = vec![];
        let mut flags = vec![];
        let mut children = vec![];
        for page in column.page_infos.iter() {
            let PageEncoding::Structural(layout) = &page.encoding else {
                vortex_bail!("expected structural Lance pages")
            };
            let parts = match layout
                .layout
                .as_ref()
                .ok_or_else(|| vortex_err!("missing layout"))?
            {
                Layout::MiniBlockLayout(l) => mini_block::nested(self, page, l)?,
                Layout::ConstantLayout(l) => constant::nested(self, page, l)?,
                Layout::FullZipLayout(l) => full_zip::nested(self, page, l)?,
                _ => vortex_bail!("unsupported nested Lance encoding"),
            };
            let rows = page.num_rows;
            let nullable = root.is_nullable();
            if !list && nullable {
                let valid = Cell::read(parts.clone(), |part| {
                    Ok(Step::Ready(Arc::clone(&part.parent), 0))
                });
                flags.push(Arc::new(Plan::packed(
                    rows,
                    DType::Bool(NonNullable),
                    valid,
                )));
                shared.push(parts.clone());
            }
            let child = Cell::read(parts, move |part| {
                let plan = if list && nullable {
                    Arc::new(Plan::nullable(
                        Arc::clone(&part.values),
                        Arc::clone(&part.parent),
                    )?)
                } else {
                    Arc::clone(&part.values)
                };
                Ok(Step::Ready(plan, 0))
            });
            children.push(Arc::new(Plan::packed(rows, dtype.clone(), child)));
        }
        let flags = if list || !root.is_nullable() {
            None
        } else {
            Some(Arc::new(Plan::concat(DType::Bool(NonNullable), flags)?))
        };
        Ok((
            Arc::new(Plan::concat(dtype.clone(), children)?),
            flags,
            shared,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field};
    use vortex_array::dtype::Nullability::Nullable;

    fn strings() -> Pages {
        Pages {
            object: 0,
            field: Field::new("x", DataType::Utf8, false),
            dtype: DType::Utf8(NonNullable),
            session: scandal_next::session::new_scan_session(),
        }
    }

    use lance_encoding::decoder::PageInfo;
    use lance_encoding::format::metadata::{ConstantLayout, PageLayout, RepDefLayer};
    use scandal_next::seam::load;

    #[test]
    fn constant_nulls_cover_each_repetition() -> VortexResult<()> {
        let mut data = strings();
        data.dtype = DType::Utf8(Nullable);
        let page = PageInfo {
            num_rows: 3,
            priority: 0,
            encoding: PageEncoding::Structural(PageLayout::default()),
            buffer_offsets_and_sizes: Arc::from([(0, 12), (12, 0)]),
        };
        let layout = ConstantLayout {
            layers: vec![
                RepDefLayer::RepdefNullableItem as i32,
                RepDefLayer::RepdefAllValidList as i32,
            ],
            ..Default::default()
        };
        let cell = constant::nested(&data, &page, &layout)?;
        let parts = load(&cell, &data.session, |_| {
            Ok(vortex_buffer::ByteBuffer::copy_from([
                1, 0, 0, 0, 1, 0, 0, 0, 1, 0, 0, 0,
            ]))
        })?;
        assert_eq!(parts.values.rows(), 3);
        Ok(())
    }
    use vortex_array::ExecutionCtx;

    #[test]
    fn omitted_levels_for_a_null_struct() -> VortexResult<()> {
        let mut data = strings();
        data.dtype = DType::Utf8(Nullable);
        let session = data.session.clone();
        let page = PageInfo {
            num_rows: 1,
            priority: 0,
            encoding: PageEncoding::Structural(PageLayout::default()),
            buffer_offsets_and_sizes: Arc::from([]),
        };
        let layout = ConstantLayout {
            layers: vec![RepDefLayer::RepdefNullableItem as i32; 2],
            ..Default::default()
        };
        let parts = load(
            &constant::nested(&data, &page, &layout)?,
            &session,
            |_| unreachable!(),
        )?;
        let bits = load(&parts.parent.array_value()?, &session, |_| unreachable!())?;
        assert_eq!(
            bits.execute_scalar(0, &mut ExecutionCtx::new(session))?
                .as_bool()
                .value(),
            Some(false)
        );
        Ok(())
    }
    #[test]
    fn empty_dictionary_list_needs_no_codes() -> VortexResult<()> {
        let data = strings();
        let dict = Arc::new(Plan::concat(data.dtype.clone(), vec![])?);
        let parts = Parts::new(
            &data,
            1,
            &[
                RepDefLayer::RepdefAllValidItem as i32,
                RepDefLayer::RepdefEmptyableList as i32,
            ],
            Some(vec![1]),
            Some(vec![1]),
            vec![],
            Some(dict),
        )?;
        assert_eq!(parts.values.rows(), 1);
        Ok(())
    }

    #[test]
    fn nullable_parent_without_pages_still_has_validity() -> VortexResult<()> {
        let column = ColumnInfo::new(0, Arc::from([]), vec![], Default::default());
        let root = DType::Struct(Default::default(), Nullable);
        let (_, validity, _) = strings().nested(&column, &root)?;
        assert_eq!(validity.map(|v| v.rows()), Some(0));
        Ok(())
    }
}
