//! Precompiled Parquet-to-Arrow-to-Vortex schema projection & `FieldLevels` metadata
//! for `ShreddedPack` (`R5`, `S1`, `S3`, `S4`, `S5`).

use std::ops::Range;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef as ArrowArrayRef};
use arrow_schema::{DataType, Field, Fields, extension::EXTENSION_TYPE_NAME_KEY};
use parquet::arrow::schema::{FieldLevels, parquet_to_arrow_field_levels};
use parquet::arrow::{ProjectionMask, arrow_reader::RowSelection, arrow_reader::RowSelector};
use parquet::schema::types::SchemaDescriptor;
use vortex_array::arrays::{
    ExtensionArray, FixedSizeListArray, ListArray, NullArray, PrimitiveArray, StructArray,
};
use vortex_array::dtype::{DType, FieldName, FieldNames, Nullability, StructFields};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_arrow::{ArrowSessionExt, IntoVortexArray, level_validity};
use vortex_buffer::{Buffer, BufferMut};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_parquet_variant::ParquetVariant;
use vortex_session::VortexSession;

use super::super::metadata::{arrow_field_to_vortex_dtype, pq_err};
use super::super::pages::hybrid_codes::PageValidity;
use super::super::pages::plain::PlainDecoder;
use scandal::plan::{Field as MaskStep, FieldMask, FieldMaskExt, FieldOrdinal, masks_for_indices};

const PARQUET_VARIANT_EXT_NAME: &str = "arrow.parquet.variant";

/// Precompiled `FieldLevels` + Arrow `Field` + Vortex `DType` descriptor for a top-level
/// nested/shredded Parquet root column.
#[derive(Clone, Debug)]
pub(crate) struct CompiledNestedField {
    pub field_levels: FieldLevels,
    pub arrow_field: Arc<Field>,
    pub leaves: Arc<[usize]>,
    pub dtype: DType,
}

impl CompiledNestedField {
    /// Compiles a `CompiledNestedField` for top-level `root_field_idx` over `leaf_range`.
    pub(crate) fn compile_root(
        parquet_schema: &SchemaDescriptor,
        full_arrow_fields: &Fields,
        root_field_idx: usize,
        leaf_range: &Range<usize>,
        arrow_field: Arc<Field>,
        dtype: DType,
    ) -> VortexResult<Self> {
        let leaf_count = count_arrow_leaves(arrow_field.data_type());
        vortex_ensure!(
            leaf_count == leaf_range.len(),
            "Arrow field leaf count ({leaf_count}) != Parquet leaf span {:?} for root {root_field_idx}",
            leaf_range
        );
        let mask = ProjectionMask::roots(parquet_schema, [root_field_idx]);
        let field_levels =
            parquet_to_arrow_field_levels(parquet_schema, mask, Some(full_arrow_fields))
                .map_err(pq_err)?;
        let leaves: Arc<[usize]> = Arc::from_iter(leaf_range.clone());
        Ok(Self {
            field_levels,
            arrow_field,
            leaves,
            dtype,
        })
    }

    /// Compiles projected masks directly in a single `parquet_to_arrow_field_levels` pass without
    /// first compiling the unprojected root field.
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn compile_projected_masks(
        parquet_schema: &SchemaDescriptor,
        full_arrow_fields: &Fields,
        root_field_idx: usize,
        leaf_range: &Range<usize>,
        arrow_field: Arc<Field>,
        dtype: DType,
        masks: &[FieldMask],
        session: &VortexSession,
    ) -> VortexResult<Self> {
        let leaf_count = count_arrow_leaves(arrow_field.data_type());
        vortex_ensure!(
            leaf_count == leaf_range.len(),
            "Arrow field leaf count ({leaf_count}) != Parquet leaf span {:?} for root {root_field_idx}",
            leaf_range
        );
        if masks.iter().any(FieldMask::matches_all) || matches!(dtype, DType::Extension(_)) {
            return Self::compile_root(
                parquet_schema,
                full_arrow_fields,
                root_field_idx,
                leaf_range,
                arrow_field,
                dtype,
            );
        }
        let (proj_arrow, proj_dtype, proj_leaves) = project_subtree(
            arrow_field.as_ref(),
            &dtype,
            leaf_range.start,
            masks,
            session,
        )?;
        let mask = ProjectionMask::leaves(parquet_schema, proj_leaves.iter().copied());
        let field_levels =
            parquet_to_arrow_field_levels(parquet_schema, mask, Some(full_arrow_fields))
                .map_err(pq_err)?;
        Ok(Self {
            field_levels,
            arrow_field: Arc::new(proj_arrow),
            leaves: Arc::from(proj_leaves),
            dtype: proj_dtype,
        })
    }

    /// Projects sub-fields `ids` of a `Struct<...>` or `List<Struct<...>>`.
    pub(crate) fn project_subfields(
        &self,
        parquet_schema: &SchemaDescriptor,
        full_arrow_fields: &Fields,
        leaf_start: usize,
        ids: &[FieldOrdinal],
        session: &VortexSession,
    ) -> VortexResult<Self> {
        let raw_indices: Vec<usize> = ids.iter().map(|f| f.0).collect();
        let masks = masks_for_indices(&self.dtype, &raw_indices);
        self.project_masks(
            parquet_schema,
            full_arrow_fields,
            leaf_start,
            &masks,
            session,
        )
    }

    /// Prunes physical Parquet leaves and projected Arrow/Vortex types under nested `&[FieldMask]`.
    pub(crate) fn project_masks(
        &self,
        parquet_schema: &SchemaDescriptor,
        full_arrow_fields: &Fields,
        leaf_start: usize,
        masks: &[FieldMask],
        session: &VortexSession,
    ) -> VortexResult<Self> {
        if masks.iter().any(FieldMask::matches_all) || matches!(self.dtype, DType::Extension(_)) {
            return Ok(self.clone());
        }
        let (proj_arrow, proj_dtype, proj_leaves) = project_subtree(
            self.arrow_field.as_ref(),
            &self.dtype,
            leaf_start,
            masks,
            session,
        )?;
        let mask = ProjectionMask::leaves(parquet_schema, proj_leaves.iter().copied());
        let field_levels =
            parquet_to_arrow_field_levels(parquet_schema, mask, Some(full_arrow_fields))
                .map_err(pq_err)?;
        Ok(Self {
            field_levels,
            arrow_field: Arc::new(proj_arrow),
            leaves: Arc::from(proj_leaves),
            dtype: proj_dtype,
        })
    }
}

/// Counts physical Parquet leaf columns represented by an Arrow `DataType`.
pub(crate) fn count_arrow_leaves(dt: &DataType) -> usize {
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

/// Converts sorted, non-overlapping RowGroup row runs (`0..rg_rows`) into a `RowSelection`
/// when `rg_runs` does not span the entire RowGroup (`0..rg_rows`).
pub(crate) fn build_row_selection(
    rg_runs: &[Range<u64>],
    rg_rows: usize,
) -> VortexResult<Option<RowSelection>> {
    if rg_runs.len() == 1 && rg_runs[0] == (0..rg_rows as u64) {
        return Ok(None);
    }
    let mut selectors = Vec::with_capacity(rg_runs.len() * 2 + 1);
    let mut cursor = 0u64;
    for run in rg_runs {
        if run.start > cursor {
            let skip = usize::try_from(run.start - cursor)
                .map_err(|e| vortex_err!("RowSelector::skip overflow: {e}"))?;
            selectors.push(RowSelector::skip(skip));
        }
        let sel = usize::try_from(run.end - run.start)
            .map_err(|e| vortex_err!("RowSelector::select overflow: {e}"))?;
        if sel > 0 {
            selectors.push(RowSelector::select(sel));
        }
        cursor = run.end;
    }
    let rg_rows_u64 = rg_rows as u64;
    if cursor < rg_rows_u64 {
        let tail = usize::try_from(rg_rows_u64 - cursor)
            .map_err(|e| vortex_err!("RowSelector tail skip overflow: {e}"))?;
        selectors.push(RowSelector::skip(tail));
    }
    Ok(Some(RowSelection::from(selectors)))
}

fn project_subtree(
    af: &Field,
    dt: &DType,
    leaf_base: usize,
    masks: &[FieldMask],
    session: &VortexSession,
) -> VortexResult<(Field, DType, Vec<usize>)> {
    let total_leaves = count_arrow_leaves(af.data_type());
    if masks.iter().any(FieldMask::matches_all) {
        let leaves = (leaf_base..leaf_base + total_leaves).collect();
        return Ok((af.clone(), dt.clone(), leaves));
    }

    match (af.data_type(), dt) {
        (DataType::Struct(arrow_fields), DType::Variant(nullability)) => {
            let mut proj_fields = Vec::with_capacity(arrow_fields.len());
            let mut leaves = Vec::new();
            let mut child_base = leaf_base;
            for c_af in arrow_fields {
                let c_span = count_arrow_leaves(c_af.data_type());
                match c_af.name().as_str() {
                    "metadata" | "value" => {
                        leaves.extend(child_base..child_base + c_span);
                        proj_fields.push(Arc::clone(c_af));
                    }
                    "typed_value" if !masks.is_empty() => {
                        let tv_dt = arrow_field_to_vortex_dtype(c_af.as_ref(), session)?;
                        let (pruned_af, _, tv_leaves) =
                            project_subtree(c_af.as_ref(), &tv_dt, child_base, masks, session)?;
                        if !tv_leaves.is_empty() {
                            leaves.extend(tv_leaves);
                            proj_fields.push(Arc::new(pruned_af));
                        }
                    }
                    _ => {
                        leaves.extend(child_base..child_base + c_span);
                        proj_fields.push(Arc::clone(c_af));
                    }
                }
                child_base += c_span;
            }
            let out_af = af
                .clone()
                .with_data_type(DataType::Struct(Fields::from(proj_fields)));
            Ok((out_af, DType::Variant(*nullability), leaves))
        }
        (DataType::Struct(arrow_fields), DType::Struct(sf, nullability)) => {
            vortex_ensure!(
                arrow_fields.len() == sf.nfields(),
                "Struct field count mismatch: Arrow={} vs Vortex={}",
                arrow_fields.len(),
                sf.nfields()
            );
            let mut child_bases = Vec::with_capacity(arrow_fields.len());
            let mut cur = leaf_base;
            for f in arrow_fields {
                child_bases.push(cur);
                cur += count_arrow_leaves(f.data_type());
            }

            let indices = masks.resolve_struct_indices(dt);
            let mut proj_arrow_fields = Vec::with_capacity(indices.len());
            let mut proj_names: Vec<FieldName> = Vec::with_capacity(indices.len());
            let mut proj_dtypes = Vec::with_capacity(indices.len());
            let mut leaves = Vec::new();

            for idx in indices {
                let name = sf
                    .field_name(idx)
                    .ok_or_else(|| vortex_err!("Struct sub-field {idx} out of bounds"))?;
                let child_dt = sf
                    .field_by_index(idx)
                    .ok_or_else(|| vortex_err!("Struct sub-dtype {idx} out of bounds"))?;
                let sub_masks = masks.step(&MaskStep::Name(name.clone()));
                let (c_af, c_dt, c_leaves) = project_subtree(
                    arrow_fields[idx].as_ref(),
                    &child_dt,
                    child_bases[idx],
                    &sub_masks,
                    session,
                )?;
                proj_arrow_fields.push(Arc::new(c_af));
                proj_names.push(name.clone());
                proj_dtypes.push(c_dt);
                leaves.extend(c_leaves);
            }
            let out_af = af
                .clone()
                .with_data_type(DataType::Struct(Fields::from(proj_arrow_fields)));
            let out_names: FieldNames = proj_names.into_iter().collect();
            let out_dt = DType::Struct(StructFields::new(out_names, proj_dtypes), *nullability);
            Ok((out_af, out_dt, leaves))
        }
        (
            DataType::List(elem_af)
            | DataType::LargeList(elem_af)
            | DataType::ListView(elem_af)
            | DataType::LargeListView(elem_af),
            DType::List(elem_dt, nullability),
        ) => {
            let elem_masks = masks.step(&MaskStep::ElementType);
            let effective = if elem_masks.is_empty() && !masks.is_empty() {
                masks
            } else {
                elem_masks.as_slice()
            };
            let (p_elem_af, p_elem_dt, leaves) =
                project_subtree(elem_af.as_ref(), elem_dt, leaf_base, effective, session)?;
            let p_elem_ref = Arc::new(p_elem_af);
            let new_dt = match af.data_type() {
                DataType::List(_) => DataType::List(p_elem_ref),
                DataType::LargeList(_) => DataType::LargeList(p_elem_ref),
                DataType::ListView(_) => DataType::ListView(p_elem_ref),
                DataType::LargeListView(_) => DataType::LargeListView(p_elem_ref),
                other => vortex_bail!("Unexpected Arrow list DataType: {other:?}"),
            };
            Ok((
                af.clone().with_data_type(new_dt),
                DType::List(Arc::new(p_elem_dt), *nullability),
                leaves,
            ))
        }
        (
            DataType::FixedSizeList(elem_af, sz),
            DType::FixedSizeList(elem_dt, list_size, nullability),
        ) => {
            let elem_masks = masks.step(&MaskStep::ElementType);
            let effective = if elem_masks.is_empty() && !masks.is_empty() {
                masks
            } else {
                elem_masks.as_slice()
            };
            let (p_elem_af, p_elem_dt, leaves) =
                project_subtree(elem_af.as_ref(), elem_dt, leaf_base, effective, session)?;
            Ok((
                af.clone()
                    .with_data_type(DataType::FixedSizeList(Arc::new(p_elem_af), *sz)),
                DType::FixedSizeList(Arc::new(p_elem_dt), *list_size, *nullability),
                leaves,
            ))
        }
        (DataType::Map(..), DType::Map(..)) => {
            // `MapArrayReader` requires both key and value leaves to be projected.
            let leaves = (leaf_base..leaf_base + total_leaves).collect();
            Ok((af.clone(), dt.clone(), leaves))
        }
        _ => {
            let leaves = (leaf_base..leaf_base + total_leaves).collect();
            Ok((af.clone(), dt.clone(), leaves))
        }
    }
}

/// Converts a decoded Arrow `ArrayRef` into a Vortex `ArrayRef` matching `(arrow_field, target_dtype)`.
///
/// Fast-paths clean `session.arrow().from_arrow_array(...)` when no plain `FixedSizeBinary(N) ->
/// DType::Binary` or pruned-shredded `Variant` overrides are needed, and recursively handles
/// arbitrary nesting of `FixedSizeBinary(N)`, `Map`, `List`, `FixedSizeList`, `Struct`, and `Variant`.
pub(crate) fn import_arrow_to_vortex(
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
        // Shredded Variant whose `typed_value` was pruned by `FieldMask` when `value` was omitted:
        // synthesize an all-null Binary placeholder to satisfy `ParquetVariant::try_new`.
        let null_bin = arrow_array::new_null_array(&DataType::Binary, st.len());
        let val_f = Field::new("value", DataType::Binary, true);
        value_arr = Some(session.arrow().from_arrow_array(null_bin, &val_f)?);
    }

    Ok(ParquetVariant::try_new(validity, metadata, value_arr, typed_value_arr)?.into_array())
}

/// Constructs an empty (0-row) Vortex `ArrayRef` of `dtype` matching `arrow_field`'s physical encodings.
#[allow(deprecated)]
pub(crate) fn empty_nested_array(arrow_field: &Field, dtype: &DType) -> VortexResult<ArrayRef> {
    let validity = if dtype.is_nullable() {
        Validity::AllValid
    } else {
        Validity::NonNullable
    };
    match dtype {
        DType::Null => Ok(NullArray::new(0).into_array()),
        DType::Extension(ext) => {
            let storage_af = Field::new(
                arrow_field.name(),
                arrow_field.data_type().clone(),
                ext.storage_dtype().is_nullable(),
            );
            let storage = empty_nested_array(&storage_af, ext.storage_dtype())?;
            Ok(ExtensionArray::try_new(ext.clone(), storage)?.into_array())
        }
        DType::Binary(_) => {
            if let DataType::FixedSizeBinary(len) = arrow_field.data_type()
                && let Ok(width) = usize::try_from(*len)
            {
                let pv = if dtype.is_nullable() {
                    PageValidity::AllValid(0)
                } else {
                    PageValidity::NonNullable(0)
                };
                return PlainDecoder::build_fixed_len_varbin_array(
                    bytes::Bytes::new(),
                    width,
                    &pv,
                    dtype.is_nullable(),
                );
            }
            Ok(vortex_array::builders::builder_with_capacity(dtype, 0).finish())
        }
        DType::Struct(sf, _) => {
            let arrow_sub = match arrow_field.data_type() {
                DataType::Struct(sub) => Some(sub),
                _ => None,
            };
            let mut cols = Vec::with_capacity(sf.nfields());
            for idx in 0..sf.nfields() {
                let f_dt = sf
                    .field_by_index(idx)
                    .ok_or_else(|| vortex_err!("Missing struct field {idx}"))?;
                let fallback_af = Field::new("", DataType::Null, f_dt.is_nullable());
                let c_af = arrow_sub
                    .and_then(|s| s.get(idx).map(Arc::as_ref))
                    .unwrap_or(&fallback_af);
                cols.push(empty_nested_array(c_af, &f_dt)?);
            }
            Ok(StructArray::try_new(sf.names().clone(), cols, 0, validity)?.into_array())
        }
        DType::List(elem_dt, _) => {
            let elem_af = match arrow_field.data_type() {
                DataType::List(f)
                | DataType::LargeList(f)
                | DataType::ListView(f)
                | DataType::LargeListView(f) => f.as_ref(),
                _ => arrow_field,
            };
            let empty_elems = empty_nested_array(elem_af, elem_dt)?;
            let mut offs = BufferMut::<i32>::with_capacity(1);
            offs.push(0);
            let offsets_arr =
                PrimitiveArray::new(offs.freeze(), Validity::NonNullable).into_array();
            // SAFETY: 0-row `ListArray` has `offsets = [0i32]` and `empty_elems.len() == 0`.
            Ok(
                unsafe { ListArray::new_unchecked(empty_elems, offsets_arr, validity) }
                    .into_array(),
            )
        }
        DType::FixedSizeList(elem_dt, list_size, _) => {
            let elem_af = match arrow_field.data_type() {
                DataType::FixedSizeList(f, _) => f.as_ref(),
                _ => arrow_field,
            };
            let empty_elems = empty_nested_array(elem_af, elem_dt)?;
            Ok(FixedSizeListArray::try_new(empty_elems, *list_size, validity, 0)?.into_array())
        }
        DType::Map(map_dtype, _) => {
            let entries_dt = map_dtype.entries_dtype();
            let fallback_entries_af = Field::new("entries", DataType::Null, false);
            let entries_af = match arrow_field.data_type() {
                DataType::Map(f, _) => f.as_ref(),
                _ => &fallback_entries_af,
            };
            let empty_elems = empty_nested_array(entries_af, &entries_dt)?;
            let lv_offsets =
                PrimitiveArray::new(Buffer::<i32>::empty(), Validity::NonNullable).into_array();
            let lv_sizes =
                PrimitiveArray::new(Buffer::<i32>::empty(), Validity::NonNullable).into_array();
            // SAFETY: 0-row `ListViewArray` has 0 offsets, 0 sizes, and 0 elements.
            let lv = unsafe {
                vortex_array::arrays::ListViewArray::new_unchecked(
                    empty_elems,
                    lv_offsets,
                    lv_sizes,
                    validity,
                )
                .with_zero_copy_to_list(true)
            };
            Ok(vortex_array::arrays::MapArray::try_new(map_dtype.clone(), lv)?.into_array())
        }
        DType::Variant(_) => {
            let meta_arr = vortex_array::builders::builder_with_capacity(
                &DType::Binary(Nullability::NonNullable),
                0,
            )
            .finish();
            let val_arr = Some(
                vortex_array::builders::builder_with_capacity(
                    &DType::Binary(Nullability::Nullable),
                    0,
                )
                .finish(),
            );
            Ok(ParquetVariant::try_new(validity, meta_arr, val_arr, None)?.into_array())
        }
        _ => Ok(vortex_array::builders::builder_with_capacity(dtype, 0).finish()),
    }
}
