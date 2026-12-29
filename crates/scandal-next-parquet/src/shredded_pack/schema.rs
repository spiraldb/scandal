use std::sync::Arc;

use arrow_array::{Array, ArrayRef as ArrowArrayRef};
use arrow_schema::{DataType, Field, extension::EXTENSION_TYPE_NAME_KEY};
use vortex_array::arrays::{FixedSizeListArray, ListArray, PrimitiveArray, StructArray};
use vortex_array::dtype::{DType, FieldNames, Nullability};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_arrow::{ArrowSessionExt, IntoVortexArray, level_validity};
use vortex_buffer::BufferMut;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_parquet_variant::ParquetVariant;
use vortex_session::VortexSession;

use super::super::metadata::arrow_field_to_vortex_dtype;
use super::super::pages::hybrid_codes::PageValidity;
use super::super::pages::plain::PlainDecoder;
const PARQUET_VARIANT_EXT_NAME: &str = "arrow.parquet.variant";

/// Counts physical Parquet leaf columns represented by an Arrow `DataType`.
pub fn count_arrow_leaves(dt: &DataType) -> usize {
    match dt {
        DataType::Struct(fields) => fields
            .iter()
            .map(|f| count_arrow_leaves(f.data_type()))
            .sum(),
        DataType::List(elem)
        | DataType::LargeList(elem)
        | DataType::ListView(elem)
        | DataType::LargeListView(elem)
        | DataType::FixedSizeList(elem, _) => count_arrow_leaves(elem.data_type()),
        DataType::Map(entries, _) => count_arrow_leaves(entries.data_type()),
        _ => 1,
    }
}

/// Converts a decoded Arrow `ArrayRef` into a Vortex `ArrayRef` matching `(arrow_field, target_dtype)`.
///
/// Fast-paths clean `session.arrow().from_arrow_array(...)` when no plain `FixedSizeBinary(N) ->
/// DType::Binary` or pruned-shredded `Variant` overrides are needed, and recursively handles
/// arbitrary nesting of `FixedSizeBinary(N)`, `Map`, `List`, `FixedSizeList`, `Struct`, and `Variant`.
pub fn import_arrow_to_vortex(
    array: ArrowArrayRef,
    arrow_field: &Field,
    target_dtype: &DType,
    session: &VortexSession,
) -> VortexResult<ArrayRef> {
    if !needs_custom_arrow_import(arrow_field, target_dtype) {
        let imported = session.arrow().from_arrow_array(array, arrow_field)?;
        vortex_ensure!(
            imported.dtype() == target_dtype,
            "Imported Vortex dtype {} != expected {target_dtype}",
            imported.dtype()
        );
        return Ok(imported);
    }
    import_custom_node(array, arrow_field, target_dtype, session)
}

fn needs_custom_arrow_import(field: &Field, dtype: &DType) -> bool {
    if field
        .metadata()
        .get(EXTENSION_TYPE_NAME_KEY)
        .is_some_and(|ext| ext == PARQUET_VARIANT_EXT_NAME)
        || dtype.is_variant()
    {
        // Use custom Variant importer when `ParquetVariant` plugin is unregistered on bare
        // `VortexSession::empty()`, when `typed_value` was pruned leaving only `metadata`,
        // or when nested `typed_value` contains plain `FixedSizeBinary(N)`.
        return true;
    }
    if matches!(dtype, DType::Extension(_)) {
        return false;
    }
    match (field.data_type(), dtype) {
        (DataType::FixedSizeBinary(_), DType::Binary(_)) => true,
        (DataType::Struct(af_fields), DType::Struct(sf, _)) => {
            af_fields.iter().enumerate().any(|(i, f)| {
                sf.field_by_index(i)
                    .is_none_or(|dt| needs_custom_arrow_import(f, &dt))
            })
        }
        (
            DataType::List(elem)
            | DataType::LargeList(elem)
            | DataType::ListView(elem)
            | DataType::LargeListView(elem),
            DType::List(elem_dt, _),
        )
        | (DataType::FixedSizeList(elem, _), DType::FixedSizeList(elem_dt, _, _)) => {
            needs_custom_arrow_import(elem.as_ref(), elem_dt)
        }
        (DataType::Map(entries, _), DType::Map(map_dt, _)) => match entries.data_type() {
            DataType::Struct(fields) if fields.len() == 2 => {
                needs_custom_arrow_import(&fields[0], &map_dt.key_dtype())
                    || needs_custom_arrow_import(&fields[1], &map_dt.value_dtype())
            }
            _ => true,
        },
        (DataType::Dictionary(_, val_dt), _) => {
            let synthetic = field.clone().with_data_type(val_dt.as_ref().clone());
            needs_custom_arrow_import(&synthetic, dtype)
        }
        _ => false,
    }
}

fn import_custom_node(
    array: ArrowArrayRef,
    field: &Field,
    target_dtype: &DType,
    session: &VortexSession,
) -> VortexResult<ArrayRef> {
    if !needs_custom_arrow_import(field, target_dtype) {
        return session.arrow().from_arrow_array(array, field);
    }

    match (field.data_type(), target_dtype) {
        (_, DType::Variant(nullability)) => {
            import_variant_struct(array, field, nullability.is_nullable(), session)
        }
        (DataType::FixedSizeBinary(_), DType::Binary(nullability)) => {
            import_fixed_size_binary_as_varbin(&array, nullability.is_nullable())
        }
        (DataType::Dictionary(_, _), DType::Binary(nullability)) => {
            let casted = arrow_cast::cast(array.as_ref(), &DataType::Binary)
                .map_err(|e| vortex_err!("Failed to unpack FixedSizeBinary dictionary: {e}"))?;
            let bin_field = Field::new(field.name(), DataType::Binary, nullability.is_nullable());
            session.arrow().from_arrow_array(casted, &bin_field)
        }
        (DataType::Struct(af_fields), DType::Struct(sf, nullability)) => {
            let st = array
                .as_any()
                .downcast_ref::<arrow_array::StructArray>()
                .ok_or_else(|| {
                    vortex_err!("Expected Arrow StructArray, got {:?}", array.data_type())
                })?;
            let validity = level_validity(st.nulls(), nullability.is_nullable())?;
            if sf.nfields() == 0 {
                return Ok(StructArray::try_new(
                    FieldNames::default(),
                    Vec::new(),
                    st.len(),
                    validity,
                )?
                .into_array());
            }
            vortex_ensure!(
                st.num_columns() == af_fields.len() && af_fields.len() == sf.nfields(),
                "Arrow StructArray columns ({}) != expected ({})",
                st.num_columns(),
                sf.nfields()
            );
            let mut cols = Vec::with_capacity(sf.nfields());
            for (idx, (col, child_af)) in st.columns().iter().zip(af_fields.iter()).enumerate() {
                let child_dt = sf
                    .field_by_index(idx)
                    .ok_or_else(|| vortex_err!("Missing struct field {idx}"))?;
                cols.push(import_arrow_to_vortex(
                    Arc::clone(col),
                    child_af.as_ref(),
                    &child_dt,
                    session,
                )?);
            }
            Ok(StructArray::try_new(sf.names().clone(), cols, st.len(), validity)?.into_array())
        }
        (DataType::List(elem_af), DType::List(elem_dt, nullability)) => {
            let list = array
                .as_any()
                .downcast_ref::<arrow_array::ListArray>()
                .ok_or_else(|| vortex_err!("Expected Arrow ListArray"))?;
            import_generic_list(
                list,
                elem_af.as_ref(),
                elem_dt,
                nullability.is_nullable(),
                session,
            )
        }
        (DataType::LargeList(elem_af), DType::List(elem_dt, nullability)) => {
            let list = array
                .as_any()
                .downcast_ref::<arrow_array::LargeListArray>()
                .ok_or_else(|| vortex_err!("Expected Arrow LargeListArray"))?;
            import_generic_list(
                list,
                elem_af.as_ref(),
                elem_dt,
                nullability.is_nullable(),
                session,
            )
        }
        (DataType::ListView(elem_af), DType::List(elem_dt, nullability)) => {
            let lv = array
                .as_any()
                .downcast_ref::<arrow_array::ListViewArray>()
                .ok_or_else(|| vortex_err!("Expected Arrow ListViewArray"))?;
            import_generic_list_view(
                lv,
                elem_af.as_ref(),
                elem_dt,
                nullability.is_nullable(),
                session,
            )
        }
        (DataType::LargeListView(elem_af), DType::List(elem_dt, nullability)) => {
            let lv = array
                .as_any()
                .downcast_ref::<arrow_array::LargeListViewArray>()
                .ok_or_else(|| vortex_err!("Expected Arrow LargeListViewArray"))?;
            import_generic_list_view(
                lv,
                elem_af.as_ref(),
                elem_dt,
                nullability.is_nullable(),
                session,
            )
        }
        (
            DataType::FixedSizeList(elem_af, _),
            DType::FixedSizeList(elem_dt, list_size, nullability),
        ) => {
            let fsl = array
                .as_any()
                .downcast_ref::<arrow_array::FixedSizeListArray>()
                .ok_or_else(|| vortex_err!("Expected Arrow FixedSizeListArray"))?;
            let elements = import_arrow_to_vortex(
                Arc::clone(fsl.values()),
                elem_af.as_ref(),
                elem_dt,
                session,
            )?;
            let validity = level_validity(fsl.nulls(), nullability.is_nullable())?;
            Ok(
                FixedSizeListArray::try_new(elements, *list_size, validity, fsl.len())?
                    .into_array(),
            )
        }
        (DataType::Map(entries_af, _), DType::Map(map_dtype, nullability)) => {
            let map = array
                .as_any()
                .downcast_ref::<arrow_array::MapArray>()
                .ok_or_else(|| vortex_err!("Expected Arrow MapArray"))?;
            let DataType::Struct(entry_fields) = entries_af.data_type() else {
                vortex_bail!("Expected Struct entries inside Arrow MapArray");
            };
            let first = usize::try_from(map.offsets()[0])
                .map_err(|e| vortex_err!("Negative MapArray start offset: {e}"))?;
            let last = usize::try_from(map.offsets()[map.offsets().len() - 1])
                .map_err(|e| vortex_err!("Negative MapArray end offset: {e}"))?;
            let trimmed_entries = map.entries().slice(first, last - first);
            let keys = import_arrow_to_vortex(
                Arc::clone(trimmed_entries.column(0)),
                entry_fields[0].as_ref(),
                &map_dtype.key_dtype(),
                session,
            )?;
            let vals = import_arrow_to_vortex(
                Arc::clone(trimmed_entries.column(1)),
                entry_fields[1].as_ref(),
                &map_dtype.value_dtype(),
                session,
            )?;
            let entries_struct = StructArray::try_new(
                FieldNames::from(["key", "value"]),
                vec![keys, vals],
                trimmed_entries.len(),
                Validity::NonNullable,
            )?
            .into_array();
            let len = map.len();
            let mut offs = BufferMut::<i32>::with_capacity(len);
            let mut sizes = BufferMut::<i32>::with_capacity(len);
            let base = map.offsets()[0];
            for w in map.offsets().windows(2) {
                offs.push(w[0] - base);
                sizes.push(w[1] - w[0]);
            }
            let validity = level_validity(map.nulls(), nullability.is_nullable())?;
            // SAFETY: `offs` and `sizes` are derived directly from validated monotonic `MapArray`
            // offsets rebased to `0..trimmed_entries.len()`, contiguous and non-overlapping.
            let lv = unsafe {
                vortex_array::arrays::ListViewArray::new_unchecked(
                    entries_struct,
                    PrimitiveArray::new(offs.freeze(), Validity::NonNullable).into_array(),
                    PrimitiveArray::new(sizes.freeze(), Validity::NonNullable).into_array(),
                    validity,
                )
                .with_zero_copy_to_list(true)
            };
            Ok(vortex_array::arrays::MapArray::try_new(map_dtype.clone(), lv)?.into_array())
        }
        _ => session.arrow().from_arrow_array(array, field),
    }
}

fn import_generic_list<O>(
    list: &arrow_array::GenericListArray<O>,
    elem_af: &Field,
    elem_dt: &DType,
    nullable: bool,
    session: &VortexSession,
) -> VortexResult<ArrayRef>
where
    O: arrow_array::OffsetSizeTrait + vortex_array::dtype::IntegerPType,
{
    let raw_offs = list.offsets();
    let first = raw_offs[0].as_usize();
    let last = raw_offs[raw_offs.len() - 1].as_usize();
    let sliced_values = list.values().slice(first, last - first);
    let elements = import_arrow_to_vortex(sliced_values, elem_af, elem_dt, session)?;
    let offsets_arr = if first == 0 {
        raw_offs.clone().into_array()
    } else {
        let base = raw_offs[0];
        let mut rebased = BufferMut::<O>::with_capacity(raw_offs.len());
        for &o in raw_offs.iter() {
            rebased.push(o - base);
        }
        PrimitiveArray::new(rebased.freeze(), Validity::NonNullable).into_array()
    };
    let validity = level_validity(list.nulls(), nullable)?;
    // SAFETY: `offsets_arr` is monotonic, non-negative, length `list.len() + 1`, ending at `elements.len()`.
    Ok(unsafe { ListArray::new_unchecked(elements, offsets_arr, validity) }.into_array())
}

fn import_generic_list_view<O>(
    lv: &arrow_array::GenericListViewArray<O>,
    elem_af: &Field,
    elem_dt: &DType,
    nullable: bool,
    session: &VortexSession,
) -> VortexResult<ArrayRef>
where
    O: arrow_array::OffsetSizeTrait + vortex_array::dtype::NativePType,
{
    let elements = import_arrow_to_vortex(Arc::clone(lv.values()), elem_af, elem_dt, session)?;
    let offsets = lv.offsets().clone().into_array();
    let sizes = lv.sizes().clone().into_array();
    let validity = level_validity(lv.nulls(), nullable)?;
    // SAFETY: `offsets` and `sizes` come from a validated Arrow `GenericListViewArray` over `lv.values()`.
    Ok(unsafe {
        vortex_array::arrays::ListViewArray::new_unchecked(elements, offsets, sizes, validity)
    }
    .into_array())
}

fn import_fixed_size_binary_as_varbin(
    array: &ArrowArrayRef,
    nullable: bool,
) -> VortexResult<ArrayRef> {
    let fsb = array
        .as_any()
        .downcast_ref::<arrow_array::FixedSizeBinaryArray>()
        .ok_or_else(|| vortex_err!("Expected FixedSizeBinaryArray, got {:?}", array.data_type()))?;
    crate::pages::array_reader::fixed_size_binary_to_varbin(fsb, nullable)
}

fn import_variant_struct(
    array: ArrowArrayRef,
    field: &Field,
    nullable: bool,
    session: &VortexSession,
) -> VortexResult<ArrayRef> {
    let DataType::Struct(sub_fields) = field.data_type() else {
        vortex_bail!(
            "Expected Arrow Struct storage for Variant field, got {:?}",
            field.data_type()
        );
    };
    let st = array
        .as_any()
        .downcast_ref::<arrow_array::StructArray>()
        .ok_or_else(|| vortex_err!("Expected Arrow StructArray for Variant"))?;
    let validity = level_validity(st.nulls(), nullable)?;

    let mut metadata_arr: Option<ArrayRef> = None;
    let mut value_arr: Option<ArrayRef> = None;
    let mut typed_value_arr: Option<ArrayRef> = None;

    for (col, child_af) in st.columns().iter().zip(sub_fields.iter()) {
        match child_af.name().as_str() {
            "metadata" => {
                let meta_dt = DType::Binary(Nullability::NonNullable);
                let meta_f = child_af.as_ref().clone().with_nullable(false);
                metadata_arr = Some(import_arrow_to_vortex(
                    Arc::clone(col),
                    &meta_f,
                    &meta_dt,
                    session,
                )?);
            }
            "value" => {
                let val_dt = DType::Binary(child_af.is_nullable().into());
                value_arr = Some(import_arrow_to_vortex(
                    Arc::clone(col),
                    child_af.as_ref(),
                    &val_dt,
                    session,
                )?);
            }
            "typed_value" => {
                let tv_dt = arrow_field_to_vortex_dtype(child_af.as_ref(), session)?;
                typed_value_arr = Some(import_arrow_to_vortex(
                    Arc::clone(col),
                    child_af.as_ref(),
                    &tv_dt,
                    session,
                )?);
            }
            _ => {}
        }
    }

    let metadata = metadata_arr
        .ok_or_else(|| vortex_err!("Parquet Variant StructArray missing `metadata` column"))?;
    if value_arr.is_none() && typed_value_arr.is_none() {
        // Shredded Variant whose `typed_value` was excluded by projection when `value` was omitted:
        // synthesize an all-null Binary placeholder to satisfy `ParquetVariant::try_new`.
        let null_bin = arrow_array::new_null_array(&DataType::Binary, st.len());
        let val_f = Field::new("value", DataType::Binary, true);
        value_arr = Some(session.arrow().from_arrow_array(null_bin, &val_f)?);
    }

    Ok(ParquetVariant::try_new(validity, metadata, value_arr, typed_value_arr)?.into_array())
}
