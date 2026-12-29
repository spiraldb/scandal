//! A blob page describes one independently addressable payload per nonempty value.
use std::sync::Arc;

use arrow::datatypes::{DataType, Field};
use lance_encoding::decoder::PageInfo;
use lance_encoding::format::metadata::BlobLayout;
use lance_encoding::format::metadata::page_layout::Layout;
use scandal_next::plan::{Cell, ColumnPlan as Plan, Span, Step};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{ConstantArray, PrimitiveArray, StructArray};
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_array::{IntoArray, VortexSessionExecute};
use vortex_arrow::ArrowSessionExt;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use crate::page::{Pages, check_flat};
use crate::{constant, full_zip, mini_block};

pub(crate) fn plan(pages: &Pages, page: &PageInfo, blob: &BlobLayout) -> VortexResult<Plan> {
    check_flat(&blob.layers)?;
    vortex_ensure!(
        matches!(pages.dtype, DType::Binary(_)),
        "expected a binary Lance blob"
    );
    let field = Field::new(
        "description",
        DataType::Struct(
            vec![
                Field::new("position", DataType::UInt64, false),
                Field::new("size", DataType::UInt64, false),
            ]
            .into(),
        ),
        false,
    );
    let descriptors = Pages {
        dtype: pages.session.arrow().from_arrow_field(&field)?,
        field,
        ..pages.clone()
    };
    let inner = match blob.inner_layout.as_ref().and_then(|l| l.layout.as_ref()) {
        Some(Layout::MiniBlockLayout(l)) => mini_block::plan(&descriptors, page, l)?,
        Some(Layout::FullZipLayout(l)) => full_zip::plan(&descriptors, page, l)?,
        Some(Layout::ConstantLayout(l)) => constant::plan(&descriptors, page, l)?,
        _ => vortex_bail!("invalid Lance blob descriptor layout"),
    };
    let rows = page.num_rows;
    let dtype = pages.dtype.clone();
    let payloads = Cell::read(inner.array_value()?, move |values| {
        let mut ctx = descriptors.session.create_execution_ctx();
        let array = values.as_ref().clone().execute::<StructArray>(&mut ctx)?;
        let mut column = |i| {
            array
                .unmasked_field(i)
                .clone()
                .execute::<PrimitiveArray>(&mut ctx)
        };
        let positions = column(0)?;
        let sizes = column(1)?;
        let ends: Arc<[u64]> = (1..=rows).collect();
        let weight = size_of_val(&*ends)
            + size_of_val(positions.as_slice::<u64>())
            + size_of_val(sizes.as_slice::<u64>());
        let object = descriptors.object;
        let ty = dtype.clone();
        let children = move |i: usize| {
            let (offset, len) = (positions.as_slice::<u64>()[i], sizes.as_slice::<u64>()[i]);
            let nullability = ty.nullability();
            if len == 0 {
                // Zero-length descriptors store the repetition and definition levels in position.
                let value = match offset {
                    0 => Scalar::binary(ByteBuffer::empty(), nullability),
                    0x1_0000 if ty.is_nullable() => Scalar::null(ty.clone()),
                    _ => vortex_bail!("invalid Lance blob levels {offset}"),
                };
                return Ok(Arc::new(Plan::constant(1, value)));
            }
            offset
                .checked_add(len)
                .ok_or_else(|| vortex_err!("Lance blob range overflow"))?;
            let span = Span {
                object,
                offset,
                len: u32::try_from(len)?,
            };
            Ok(Arc::new(Plan::array(1, ty.clone(), span, move |bytes| {
                Ok(ConstantArray::new(Scalar::binary(bytes.clone(), nullability), 1).into_array())
            })))
        };
        Ok(Step::Ready(
            Arc::new(Plan::lazy(dtype.clone(), ends, children)?),
            weight,
        ))
    });
    Ok(Plan::packed(rows, pages.dtype.clone(), payloads))
}
