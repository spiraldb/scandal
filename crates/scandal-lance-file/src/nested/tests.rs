use super::*;
use crate::constant;
use arrow::datatypes::{DataType, Field};
use lance_encoding::decoder::{PageEncoding, PageInfo};
use lance_encoding::format::metadata::{ConstantLayout, PageLayout, RepDefLayer};
use scandal::plan::Cell;
use scandal::seam::load;
use vortex_array::ExecutionCtx;
use vortex_array::dtype::Nullability::{NonNullable, Nullable};

fn strings() -> Pages {
    Pages {
        object: 0,
        field: Field::new("x", DataType::Utf8, false),
        dtype: DType::Utf8(NonNullable),
        session: scandal::session::new_scan_session(),
    }
}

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
    let path = Path::decode(&[parts], 0..3, &[(None, true); 2], &data)?;
    assert_eq!(path.layers[0].offsets.as_slice(), [0, 2, 4, 6]);
    assert_eq!(path.values.rows(), 6);
    assert!(path.layers[1].valid.iter().eq([false; 6]));
    Ok(())
}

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
    let path = Path::decode(&[parts], 0..1, &[(None, true); 2], &data)?;
    let bits = load(
        &path.layers[0].flags().array_value()?,
        &session,
        |_| unreachable!(),
    )?;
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
        &[
            RepDefLayer::RepdefAllValidItem as i32,
            RepDefLayer::RepdefEmptyableList as i32,
        ],
        Some(vec![1]),
        Some(vec![1]),
        Plan::concat(data.dtype.clone(), vec![])?,
        Some(dict),
    )?;
    let path = Path::decode(&[Arc::new(parts)], 0..1, &[(None, true); 2], &data)?;
    assert_eq!(path.layers[0].offsets.as_slice(), [0, 0]);
    Ok(())
}

#[test]
fn nullable_parent_without_pages_still_has_validity() -> VortexResult<()> {
    let data = strings();
    let column = Cell::ready(Arc::new(lance_encoding::decoder::ColumnInfo::new(
        0,
        Arc::from([]),
        vec![],
        Default::default(),
    )));
    let dtype = DType::struct_([("x", data.dtype.clone())], Nullable);
    let plan = Binding {
        rows: 0,
        session: &data.session,
        leaf: &mut |ty| {
            if ty.is_struct() {
                return Ok(None);
            }
            Ok(Some(Leaf {
                pages: data.clone(),
                sizes: vec![],
                metadata: column.clone(),
            }))
        },
    }
    .bind(&dtype)?;
    assert!(matches!(plan.shape(), scandal::plan::Shape::Validity{valid,..} if valid.rows()==0));
    Ok(())
}
