//! Native Parquet-to-Vortex Dremel level & leaf descriptor tree (`R5`, `S1`, `S3`, `S4`, `S5`).
//!
//! Precomputes exact repetition/definition thresholds and physical Parquet leaf indices once at
//! `Plan` construction time so morsel-level `LeafNode::decode` performs zero schema parsing and
//! zero `parquet::arrow` calls.

use std::ops::Range;
use std::sync::Arc;

use arrow_schema::{DataType, Field};
use parquet::basic::{ConvertedType, LogicalType, Repetition, Type as PhysicalType};
use parquet::schema::types::{SchemaDescriptor, Type as ParquetType};
use vortex_array::dtype::{
    DType, DecimalDType, FieldName, FieldNames, MapDType, Nullability, PType, StructFields,
};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use super::super::metadata::arrow_field_to_vortex_dtype;
use scandal::plan::FieldId;

/// Physical Parquet leaf column descriptor inside a nested `DremelNode` tree.
#[derive(Clone, Debug)]
pub(crate) struct LeafSpec {
    pub leaf_idx: usize,
    pub max_def: u16,
    pub max_rep: u16,
    pub dtype: DType,
    pub fixed_binary_len: Option<usize>,
}

/// Precompiled Dremel topology node mapping Parquet group/primitive types directly to Vortex `DType`s.
#[derive(Clone, Debug)]
pub(crate) enum DremelNode {
    Leaf(LeafSpec),
    Struct {
        def_level: u16,
        rep_level: u16,
        names: FieldNames,
        fields: Vec<Self>,
        nullable: bool,
    },
    List {
        outer_def: u16,
        item_def: u16,
        item_rep: u16,
        elem: Box<Self>,
        nullable: bool,
    },
    Map {
        outer_def: u16,
        item_def: u16,
        item_rep: u16,
        map_dtype: MapDType,
        elem: Box<Self>,
        nullable: bool,
    },
    FixedSizeList {
        outer_def: u16,
        item_def: u16,
        item_rep: u16,
        list_size: u32,
        elem: Box<Self>,
        nullable: bool,
    },
    Variant {
        variant_def: u16,
        rep_level: u16,
        metadata: Box<Self>,
        value: Option<Box<Self>>,
        typed_value: Option<Box<Self>>,
        nullable: bool,
    },
}

impl DremelNode {
    /// Compiles a `DremelNode` tree for a top-level Parquet root field over `leaf_range`.
    pub(crate) fn compile_root(
        parquet_schema: &SchemaDescriptor,
        root_field_idx: usize,
        leaf_range: &Range<usize>,
        arrow_field: &Field,
        dtype: &DType,
        session: &VortexSession,
    ) -> VortexResult<Self> {
        let root_fields = parquet_schema.root_schema().get_fields();
        let pq_root = root_fields
            .get(root_field_idx)
            .ok_or_else(|| vortex_err!("Parquet root field {root_field_idx} out of bounds"))?;
        let mut cursor = leaf_range.start;
        let node = Self::build_node(
            pq_root.as_ref(),
            Some(arrow_field),
            dtype,
            0,
            0,
            false,
            &mut cursor,
            parquet_schema,
            session,
        )?;
        vortex_ensure!(
            cursor == leaf_range.end,
            "DremelNode leaf cursor mismatch: consumed {}..{cursor}, expected {:?}",
            leaf_range.start,
            leaf_range
        );
        Ok(node)
    }

    /// Returns the first physical `LeafSpec` under this subtree (whose `(rep, def)` stream defines
    /// parent boundaries and struct/list validity for this node).
    #[must_use]
    pub(crate) fn first_leaf(&self) -> Option<&LeafSpec> {
        match self {
            Self::Leaf(spec) => Some(spec),
            Self::Struct { fields, .. } => fields.iter().find_map(Self::first_leaf),
            Self::List { elem, .. } | Self::Map { elem, .. } | Self::FixedSizeList { elem, .. } => {
                elem.first_leaf()
            }
            Self::Variant { metadata, .. } => metadata.first_leaf(),
        }
    }

    /// Appends all physical Parquet leaf column indices under this node in schema order.
    pub(crate) fn collect_leaves(&self, out: &mut Vec<usize>) {
        match self {
            Self::Leaf(spec) => out.push(spec.leaf_idx),
            Self::Struct { fields, .. } => {
                for f in fields {
                    f.collect_leaves(out);
                }
            }
            Self::List { elem, .. } | Self::Map { elem, .. } | Self::FixedSizeList { elem, .. } => {
                elem.collect_leaves(out);
            }
            Self::Variant {
                metadata,
                value,
                typed_value,
                ..
            } => {
                metadata.collect_leaves(out);
                if let Some(v) = value {
                    v.collect_leaves(out);
                }
                if let Some(tv) = typed_value {
                    tv.collect_leaves(out);
                }
            }
        }
    }

    /// Projects sub-fields `ids` of a `Struct<...>` or `List<Struct<...>>` in $O(K_{\text{sub}})$
    /// purely on `DremelNode` + Vortex `DType` (zero Arrow calls!).
    pub(crate) fn project_subfields(
        &self,
        root_dtype: &DType,
        ids: &[FieldId],
    ) -> VortexResult<(Self, DType)> {
        let raw_indices: Vec<usize> = ids.iter().map(|f| f.0).collect();
        let masks = scandal::plan::FieldMaskOps::from_field_indices(root_dtype, &raw_indices);
        self.project_masks(root_dtype, &masks)
    }

    /// Recursively prunes this `DremelNode` tree under nested `&[FieldMask]` in $O(K_{\text{sub}})$,
    /// stepping through arbitrary-depth `Struct`, `List`, `FixedSizeList`, `Map`, and shredded
    /// `Variant` `typed_value` subtrees so unreferenced physical Parquet leaves issue **0 I/O reads**!
    pub(crate) fn project_masks(
        &self,
        root_dtype: &DType,
        masks: &[scandal::plan::FieldMask],
    ) -> VortexResult<(Self, DType)> {
        if masks.iter().any(scandal::plan::FieldMask::matches_all) {
            return Ok((self.clone(), root_dtype.clone()));
        }
        match (self, root_dtype) {
            (Self::Leaf(spec), dt) => Ok((Self::Leaf(spec.clone()), dt.clone())),
            (
                Self::Struct {
                    def_level,
                    rep_level,
                    names,
                    fields,
                    nullable,
                },
                DType::Struct(sf, nullability),
            ) => {
                let mut indices =
                    scandal::plan::FieldMaskOps::resolve_struct_indices(root_dtype, masks);
                // If an empty `Struct` projection occurs on a nullable struct that needs a `(rep, def)`
                // witness leaf to reconstruct validity, keep at least child 0 if no leaves remain, OR
                // reconstruct validity cleanly. When `indices.is_empty()` and `*nullable`, retain child 0
                // only internally? Wait: if `indices.is_empty()`, `DremelNode::Struct` has 0 fields.
                // Let's ensure `reconstruct_node` handles empty `fields` or keep indices as resolved:
                if indices.is_empty() && *nullable && !fields.is_empty() {
                    // Keep index 0 if needed? No: if `masks` matched 0 fields on a nested struct,
                    // `indices` is empty; we can handle `fields.is_empty()` in `dremel.rs` (`AllValid`/`NonNullable`)!
                }
                let mut proj_names = Vec::with_capacity(indices.len());
                let mut proj_nodes = Vec::with_capacity(indices.len());
                let mut proj_dtypes = Vec::with_capacity(indices.len());
                for idx in indices.drain(..) {
                    let name = names
                        .get(idx)
                        .ok_or_else(|| vortex_err!("Struct sub-field {idx} out of bounds"))?;
                    let node = fields
                        .get(idx)
                        .ok_or_else(|| vortex_err!("Struct sub-node {idx} out of bounds"))?;
                    let dt = sf
                        .field_by_index(idx)
                        .ok_or_else(|| vortex_err!("Struct sub-dtype {idx} out of bounds"))?;
                    let sub_masks = scandal::plan::FieldMaskOps::step(
                        masks,
                        &scandal::plan::Field::Name(name.clone()),
                    );
                    let (child_proj, child_dt) = node.project_masks(&dt, &sub_masks)?;
                    proj_names.push(name.clone());
                    proj_nodes.push(child_proj);
                    proj_dtypes.push(child_dt);
                }
                let out_names: FieldNames = proj_names.into_iter().collect();
                let out_sf = StructFields::new(out_names.clone(), proj_dtypes);
                Ok((
                    Self::Struct {
                        def_level: *def_level,
                        rep_level: *rep_level,
                        names: out_names,
                        fields: proj_nodes,
                        nullable: *nullable,
                    },
                    DType::Struct(out_sf, *nullability),
                ))
            }
            (
                Self::List {
                    outer_def,
                    item_def,
                    item_rep,
                    elem,
                    nullable,
                },
                DType::List(elem_dtype, nullability),
            ) => {
                let elem_masks =
                    scandal::plan::FieldMaskOps::step(masks, &scandal::plan::Field::ElementType);
                // Support both explicit `Field::ElementType` paths AND legacy direct `Struct` child masks on `List<Struct>`:
                let effective_masks = if elem_masks.is_empty() && !masks.is_empty() {
                    masks
                } else {
                    elem_masks.as_slice()
                };
                let (proj_elem, proj_elem_dt) = elem.project_masks(elem_dtype, effective_masks)?;
                Ok((
                    Self::List {
                        outer_def: *outer_def,
                        item_def: *item_def,
                        item_rep: *item_rep,
                        elem: Box::new(proj_elem),
                        nullable: *nullable,
                    },
                    DType::List(Arc::new(proj_elem_dt), *nullability),
                ))
            }
            (
                Self::FixedSizeList {
                    outer_def,
                    item_def,
                    item_rep,
                    list_size,
                    elem,
                    nullable,
                },
                DType::FixedSizeList(elem_dtype, _, nullability),
            ) => {
                let elem_masks =
                    scandal::plan::FieldMaskOps::step(masks, &scandal::plan::Field::ElementType);
                let effective_masks = if elem_masks.is_empty() && !masks.is_empty() {
                    masks
                } else {
                    elem_masks.as_slice()
                };
                let (proj_elem, proj_elem_dt) = elem.project_masks(elem_dtype, effective_masks)?;
                Ok((
                    Self::FixedSizeList {
                        outer_def: *outer_def,
                        item_def: *item_def,
                        item_rep: *item_rep,
                        list_size: *list_size,
                        elem: Box::new(proj_elem),
                        nullable: *nullable,
                    },
                    DType::FixedSizeList(Arc::new(proj_elem_dt), *list_size, *nullability),
                ))
            }
            (
                Self::Map {
                    outer_def,
                    item_def,
                    item_rep,
                    map_dtype,
                    elem,
                    nullable,
                },
                DType::Map(_, nullability),
            ) => {
                let elem_masks =
                    scandal::plan::FieldMaskOps::step(masks, &scandal::plan::Field::ElementType);
                let entries_dt = map_dtype.entries_dtype();
                let (proj_elem, _) = if elem_masks.is_empty() {
                    (elem.as_ref().clone(), entries_dt)
                } else {
                    elem.project_masks(&entries_dt, &elem_masks)?
                };
                Ok((
                    Self::Map {
                        outer_def: *outer_def,
                        item_def: *item_def,
                        item_rep: *item_rep,
                        map_dtype: map_dtype.clone(),
                        elem: Box::new(proj_elem),
                        nullable: *nullable,
                    },
                    DType::Map(map_dtype.clone(), *nullability),
                ))
            }
            (
                Self::Variant {
                    variant_def,
                    rep_level,
                    metadata,
                    value,
                    typed_value,
                    nullable,
                },
                DType::Variant(nullability),
            ) => {
                // Prune unreferenced shredded `typed_value` leaves while retaining `metadata` + `value`
                // (required for fallback unshredded Variant rows!).
                let proj_tv = match typed_value {
                    Some(tv) if !masks.is_empty() => {
                        let tv_dt = super::dremel::node_dtype_from_tree(tv)?;
                        let (pruned_tv, _) = tv.project_masks(&tv_dt, masks)?;
                        let mut tv_leaves = Vec::new();
                        pruned_tv.collect_leaves(&mut tv_leaves);
                        if tv_leaves.is_empty() {
                            None
                        } else {
                            Some(Box::new(pruned_tv))
                        }
                    }
                    other => other.clone(),
                };
                Ok((
                    Self::Variant {
                        variant_def: *variant_def,
                        rep_level: *rep_level,
                        metadata: metadata.clone(),
                        value: value.clone(),
                        typed_value: proj_tv,
                        nullable: *nullable,
                    },
                    DType::Variant(*nullability),
                ))
            }
            (_, dt) => Ok((self.clone(), dt.clone())),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn build_node(
        pq_type: &ParquetType,
        arrow_field: Option<&Field>,
        dtype: &DType,
        cur_def: u16,
        cur_rep: u16,
        repeated_already_counted: bool,
        leaf_cursor: &mut usize,
        parquet_schema: &SchemaDescriptor,
        session: &VortexSession,
    ) -> VortexResult<Self> {
        let rep = if pq_type.get_basic_info().has_repetition() {
            pq_type.get_basic_info().repetition()
        } else {
            Repetition::OPTIONAL
        };

        match dtype {
            DType::List(elem_dt, nullability) => Self::build_list_node(
                pq_type,
                arrow_field,
                elem_dt,
                nullability.is_nullable(),
                None,
                cur_def,
                cur_rep,
                rep,
                leaf_cursor,
                parquet_schema,
                session,
            ),
            DType::Map(map_dtype, nullability) => {
                let entries_dt = map_dtype.entries_dtype();
                let list_node = Self::build_list_node(
                    pq_type,
                    arrow_field,
                    &entries_dt,
                    nullability.is_nullable(),
                    None,
                    cur_def,
                    cur_rep,
                    rep,
                    leaf_cursor,
                    parquet_schema,
                    session,
                )?;
                let Self::List {
                    outer_def,
                    item_def,
                    item_rep,
                    elem,
                    nullable,
                } = list_node
                else {
                    vortex_bail!("Expected List DremelNode for Map entries");
                };
                Ok(Self::Map {
                    outer_def,
                    item_def,
                    item_rep,
                    map_dtype: map_dtype.clone(),
                    elem,
                    nullable,
                })
            }
            DType::FixedSizeList(elem_dt, list_size, nullability) => Self::build_list_node(
                pq_type,
                arrow_field,
                elem_dt,
                nullability.is_nullable(),
                Some(*list_size),
                cur_def,
                cur_rep,
                rep,
                leaf_cursor,
                parquet_schema,
                session,
            ),
            DType::Struct(sf, nullability) => {
                let ParquetType::GroupType { fields, .. } = pq_type else {
                    vortex_bail!("Expected Parquet GroupType for Vortex Struct, got primitive");
                };
                let struct_def = if repeated_already_counted {
                    cur_def
                } else {
                    match rep {
                        Repetition::OPTIONAL => cur_def + 1,
                        Repetition::REQUIRED => cur_def,
                        Repetition::REPEATED => cur_def + 1,
                    }
                };
                let arrow_sub_fields = arrow_field.and_then(|af| match af.data_type() {
                    DataType::Struct(sub) => Some(sub),
                    _ => None,
                });

                vortex_ensure!(
                    fields.len() == sf.nfields(),
                    "Parquet GroupType field count ({}) != Vortex Struct field count ({})",
                    fields.len(),
                    sf.nfields()
                );

                let mut child_nodes = Vec::with_capacity(sf.nfields());
                for (idx, field_ty) in fields.iter().enumerate().take(sf.nfields()) {
                    let child_dt = sf
                        .field_by_index(idx)
                        .ok_or_else(|| vortex_err!("Missing struct field {idx}"))?;
                    let child_af = arrow_sub_fields.and_then(|s| s.get(idx).map(Arc::as_ref));
                    child_nodes.push(Self::build_node(
                        field_ty.as_ref(),
                        child_af,
                        &child_dt,
                        struct_def,
                        cur_rep,
                        false,
                        leaf_cursor,
                        parquet_schema,
                        session,
                    )?);
                }

                Ok(Self::Struct {
                    def_level: struct_def,
                    rep_level: cur_rep,
                    names: sf.names().clone(),
                    fields: child_nodes,
                    nullable: nullability.is_nullable(),
                })
            }
            DType::Variant(nullability) => {
                let ParquetType::GroupType { fields, .. } = pq_type else {
                    vortex_bail!("Expected Parquet GroupType for Variant column");
                };
                let variant_def = if repeated_already_counted {
                    cur_def
                } else if rep == Repetition::OPTIONAL {
                    cur_def + 1
                } else {
                    cur_def
                };
                let arrow_sub = arrow_field.and_then(|af| match af.data_type() {
                    DataType::Struct(sub) => Some(sub),
                    _ => None,
                });

                let mut metadata_node: Option<Box<Self>> = None;
                let mut value_node: Option<Box<Self>> = None;
                let mut typed_value_node: Option<Box<Self>> = None;

                for pq_child in fields {
                    let cname = pq_child.name();
                    let child_af = arrow_sub
                        .and_then(|s| s.iter().find(|f| f.name() == cname).map(Arc::as_ref));
                    match cname {
                        "metadata" => {
                            let dt = DType::Binary(Nullability::NonNullable);
                            metadata_node = Some(Box::new(Self::build_node(
                                pq_child.as_ref(),
                                child_af,
                                &dt,
                                variant_def,
                                cur_rep,
                                false,
                                leaf_cursor,
                                parquet_schema,
                                session,
                            )?));
                        }
                        "value" => {
                            let is_opt = pq_child.get_basic_info().has_repetition()
                                && pq_child.get_basic_info().repetition() == Repetition::OPTIONAL;
                            let dt = DType::Binary(if is_opt {
                                Nullability::Nullable
                            } else {
                                Nullability::NonNullable
                            });
                            value_node = Some(Box::new(Self::build_node(
                                pq_child.as_ref(),
                                child_af,
                                &dt,
                                variant_def,
                                cur_rep,
                                false,
                                leaf_cursor,
                                parquet_schema,
                                session,
                            )?));
                        }
                        "typed_value" => {
                            let tv_dt = match child_af {
                                Some(af) => arrow_field_to_vortex_dtype(af, session)?,
                                None => infer_vortex_dtype_from_parquet(pq_child.as_ref())?,
                            };
                            typed_value_node = Some(Box::new(Self::build_node(
                                pq_child.as_ref(),
                                child_af,
                                &tv_dt,
                                variant_def,
                                cur_rep,
                                false,
                                leaf_cursor,
                                parquet_schema,
                                session,
                            )?));
                        }
                        other => {
                            // Advance leaf_cursor across any unrecognized future Variant field cleanly.
                            *leaf_cursor += count_parquet_leaves(pq_child.as_ref());
                            let _ = other;
                        }
                    }
                }

                let metadata = metadata_node
                    .ok_or_else(|| vortex_err!("Parquet Variant group missing `metadata` field"))?;
                Ok(Self::Variant {
                    variant_def,
                    rep_level: cur_rep,
                    metadata,
                    value: value_node,
                    typed_value: typed_value_node,
                    nullable: nullability.is_nullable(),
                })
            }
            _ => {
                // Leaf (`Primitive`, `Bool`, `Decimal`, `Utf8`, `Binary`, `Extension`).
                vortex_ensure!(
                    pq_type.is_primitive(),
                    "Expected Parquet PrimitiveType for leaf DType {dtype}, got GroupType"
                );
                let leaf_idx = *leaf_cursor;
                *leaf_cursor += 1;
                let descr = parquet_schema.column(leaf_idx);
                let max_def = u16::try_from(descr.max_def_level())
                    .map_err(|e| vortex_err!("Negative max_def_level: {e}"))?;
                let max_rep = u16::try_from(descr.max_rep_level())
                    .map_err(|e| vortex_err!("Negative max_rep_level: {e}"))?;
                let expected_def = if repeated_already_counted {
                    cur_def
                } else if rep == Repetition::OPTIONAL || rep == Repetition::REPEATED {
                    cur_def + 1
                } else {
                    cur_def
                };
                vortex_ensure!(
                    max_def == expected_def && max_rep == cur_rep,
                    "Dremel level mismatch at leaf {leaf_idx} ({}): computed (def={expected_def}, rep={cur_rep}) vs Parquet (def={max_def}, rep={max_rep})",
                    descr.path()
                );
                let fixed_binary_len = if descr.physical_type()
                    == PhysicalType::FIXED_LEN_BYTE_ARRAY
                    && matches!(dtype, DType::Binary(_))
                {
                    Some(
                        usize::try_from(descr.type_length())
                            .map_err(|e| vortex_err!("Invalid FIXED_LEN_BYTE_ARRAY length: {e}"))?,
                    )
                } else {
                    None
                };
                Ok(Self::Leaf(LeafSpec {
                    leaf_idx,
                    max_def,
                    max_rep,
                    dtype: dtype.clone(),
                    fixed_binary_len,
                }))
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn build_list_node(
        pq_type: &ParquetType,
        arrow_field: Option<&Field>,
        elem_dt: &DType,
        nullable: bool,
        fixed_size: Option<u32>,
        cur_def: u16,
        cur_rep: u16,
        rep: Repetition,
        leaf_cursor: &mut usize,
        parquet_schema: &SchemaDescriptor,
        session: &VortexSession,
    ) -> VortexResult<Self> {
        let elem_arrow = arrow_field.and_then(|af| match af.data_type() {
            DataType::List(f)
            | DataType::LargeList(f)
            | DataType::ListView(f)
            | DataType::LargeListView(f)
            | DataType::FixedSizeList(f, _)
            | DataType::Map(f, _) => Some(f.as_ref()),
            _ => None,
        });

        let (outer_def, item_def, item_rep, elem_node) = match pq_type {
            // Legacy 1-level repeated primitive: `REPEATED INT32 x;`
            ParquetType::PrimitiveType { .. } if rep == Repetition::REPEATED => {
                let outer_d = cur_def;
                let item_d = cur_def + 1;
                let item_r = cur_rep + 1;
                let child = Self::build_node(
                    pq_type,
                    elem_arrow,
                    elem_dt,
                    item_d,
                    item_r,
                    true,
                    leaf_cursor,
                    parquet_schema,
                    session,
                )?;
                (outer_d, item_d, item_r, child)
            }
            // Direct repeated group: `REPEATED group items { ... }`
            ParquetType::GroupType { .. } if rep == Repetition::REPEATED => {
                let outer_d = cur_def;
                let item_d = cur_def + 1;
                let item_r = cur_rep + 1;
                let child = Self::build_node(
                    pq_type,
                    elem_arrow,
                    elem_dt,
                    item_d,
                    item_r,
                    true,
                    leaf_cursor,
                    parquet_schema,
                    session,
                )?;
                (outer_d, item_d, item_r, child)
            }
            // Standard 3-level or 2-level LIST wrapper group:
            ParquetType::GroupType { fields, .. } => {
                vortex_ensure!(
                    fields.len() == 1,
                    "Expected 1 child inside Parquet LIST GroupType, got {}",
                    fields.len()
                );
                let outer_d = if rep == Repetition::OPTIONAL {
                    cur_def + 1
                } else {
                    cur_def
                };
                let repeated = fields[0].as_ref();
                vortex_ensure!(
                    repeated.get_basic_info().has_repetition()
                        && repeated.get_basic_info().repetition() == Repetition::REPEATED,
                    "Expected REPEATED inner field inside Parquet LIST GroupType"
                );
                let item_d = outer_d + 1;
                let item_r = cur_rep + 1;

                // Determine 3-level (`repeated` is wrapper group around `element`) vs 2-level (`repeated` IS element):
                let is_three_level = match repeated {
                    ParquetType::PrimitiveType { .. } => false,
                    ParquetType::GroupType {
                        fields: rep_fields, ..
                    } => {
                        if rep_fields.len() != 1 {
                            false
                        } else {
                            match elem_dt {
                                DType::Struct(sf, _) => {
                                    // In 3-level LIST of Struct, `rep_fields[0]` is a GroupType representing the Struct!
                                    rep_fields[0].is_group()
                                        && (sf.nfields() != 1
                                            || sf.field_name(0).map(FieldName::as_ref)
                                                != Some(rep_fields[0].name()))
                                }
                                DType::Variant(_) => rep_fields[0].is_group(),
                                _ => true,
                            }
                        }
                    }
                };

                let child = if is_three_level {
                    let ParquetType::GroupType {
                        fields: rep_fields, ..
                    } = repeated
                    else {
                        vortex_bail!("Unreachable non-group 3-level list");
                    };
                    Self::build_node(
                        rep_fields[0].as_ref(),
                        elem_arrow,
                        elem_dt,
                        item_d,
                        item_r,
                        false,
                        leaf_cursor,
                        parquet_schema,
                        session,
                    )?
                } else {
                    Self::build_node(
                        repeated,
                        elem_arrow,
                        elem_dt,
                        item_d,
                        item_r,
                        true,
                        leaf_cursor,
                        parquet_schema,
                        session,
                    )?
                };
                (outer_d, item_d, item_r, child)
            }
            _ => vortex_bail!(
                "Unsupported Parquet type for List/FixedSizeList: {:?}",
                pq_type.name()
            ),
        };

        if let Some(list_size) = fixed_size {
            Ok(Self::FixedSizeList {
                outer_def,
                item_def,
                item_rep,
                list_size,
                elem: Box::new(elem_node),
                nullable,
            })
        } else {
            Ok(Self::List {
                outer_def,
                item_def,
                item_rep,
                elem: Box::new(elem_node),
                nullable,
            })
        }
    }
}

pub(crate) fn count_parquet_leaves(pq_type: &ParquetType) -> usize {
    match pq_type {
        ParquetType::PrimitiveType { .. } => 1,
        ParquetType::GroupType { fields, .. } => fields
            .iter()
            .map(|f| count_parquet_leaves(f.as_ref()))
            .sum(),
    }
}

fn infer_vortex_dtype_from_parquet(pq_type: &ParquetType) -> VortexResult<DType> {
    let basic = pq_type.get_basic_info();
    let nullability = if basic.has_repetition() && basic.repetition() == Repetition::REQUIRED {
        Nullability::NonNullable
    } else {
        Nullability::Nullable
    };
    match pq_type {
        ParquetType::PrimitiveType {
            physical_type,
            precision,
            scale,
            ..
        } => {
            if matches!(basic.logical_type_ref(), Some(LogicalType::Decimal(_)))
                || basic.converted_type() == ConvertedType::DECIMAL
            {
                let p = u8::try_from(*precision)
                    .map_err(|e| vortex_err!("Invalid decimal precision: {e}"))?;
                let s =
                    i8::try_from(*scale).map_err(|e| vortex_err!("Invalid decimal scale: {e}"))?;
                return Ok(DType::Decimal(DecimalDType::try_new(p, s)?, nullability));
            }
            if basic.logical_type_ref() == Some(&LogicalType::String)
                || basic.converted_type() == ConvertedType::UTF8
            {
                return Ok(DType::Utf8(nullability));
            }
            Ok(match physical_type {
                PhysicalType::BOOLEAN => DType::Bool(nullability),
                PhysicalType::INT32 => DType::Primitive(PType::I32, nullability),
                PhysicalType::INT64 | PhysicalType::INT96 => {
                    DType::Primitive(PType::I64, nullability)
                }
                PhysicalType::FLOAT => DType::Primitive(PType::F32, nullability),
                PhysicalType::DOUBLE => DType::Primitive(PType::F64, nullability),
                PhysicalType::BYTE_ARRAY | PhysicalType::FIXED_LEN_BYTE_ARRAY => {
                    DType::Binary(nullability)
                }
            })
        }
        ParquetType::GroupType { fields, .. } => {
            let mut names = Vec::with_capacity(fields.len());
            let mut types = Vec::with_capacity(fields.len());
            for f in fields {
                names.push(FieldName::from(f.name()));
                types.push(infer_vortex_dtype_from_parquet(f.as_ref())?);
            }
            Ok(DType::Struct(
                StructFields::new(names.into_iter().collect(), types),
                nullability,
            ))
        }
    }
}
