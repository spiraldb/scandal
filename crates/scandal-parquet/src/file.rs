//! Row groups and fields.

use std::sync::{Arc, OnceLock};

use crate::ParquetBloom;
use crate::ParquetStatsExtractor;
use crate::metadata::arrow_schema_to_vortex_dtype;
use arrow_schema::SchemaRef;
use parquet::arrow::{ProjectionMask, parquet_to_arrow_schema_by_columns};
use parquet::basic::{ConvertedType, Repetition};
use parquet::file::metadata::ParquetMetaData;
use parquet::schema::types::Type;
use scandal::condition::MembershipClause;
use scandal::condition::{Membership, ZoneColumns, ZoneTable};
use scandal::plan::FieldOrdinal;
use scandal::plan::{
    Cell, Children, Evidence, FieldIds, FieldPath, FloatOrder, NullsOrder, Plan, SortDirection,
    SortKey, Step,
};
use vortex_array::VortexSessionExecute;
use vortex_array::dtype::DType;
use vortex_error::{VortexExpect, VortexResult, vortex_ensure, vortex_err};

use vortex_temporal::datetime::{AnyTemporal, TemporalMetadata};

use crate::chunk::Chunk;
use crate::footer::Footer;
use crate::nested;
use crate::pages;
use crate::stats;

/// Physical row groups and fields available to a table binding.
pub struct File {
    footer: Arc<Footer>,
    dtype: DType,
    projection: Option<Projection>,
    /// Row groups that have rows.
    groups: Arc<[usize]>,
    zones: Vec<OnceLock<Cell<ZoneTable>>>,
    row_ends: Arc<[u64]>,
}

/// The file's physical ordinals survive pruning, even through a list of structs.
struct Projection {
    schema: SchemaRef,
    roots: Vec<usize>,
    leaves: Vec<Vec<usize>>,
}

impl Projection {
    fn new(footer: &Footer, selected: &[usize]) -> VortexResult<Self> {
        let meta = footer.metadata.file_metadata();
        let desc = meta.schema_descr();
        vortex_ensure!(
            selected.iter().all(|&i| i < desc.num_columns()),
            "invalid Parquet leaf ordinal"
        );
        let mask = ProjectionMask::leaves(desc, selected.iter().copied());
        let mut roots = Vec::new();
        let mut leaves = Vec::new();
        for root in 0..footer.schema.arrow_schema().fields().len() {
            let range = footer
                .schema
                .leaf_range(FieldOrdinal(root))
                .vortex_expect("root field");
            let included: Vec<_> = range.filter(|&i| mask.leaf_included(i)).collect();
            if !included.is_empty() {
                roots.push(root);
                leaves.push(included);
            }
        }
        let schema = parquet_to_arrow_schema_by_columns(desc, mask, meta.key_value_metadata())
            .map_err(|e| vortex_err!("{e}"))?;
        vortex_ensure!(
            schema.fields().len() == roots.len(),
            "invalid nested projection"
        );
        Ok(Self {
            schema: Arc::new(schema),
            roots,
            leaves,
        })
    }
}

fn has_ids(field: &Type) -> bool {
    field.get_basic_info().has_id()
        || field.is_group() && field.get_fields().iter().any(|f| has_ids(f))
}

// The repeated wrappers around a list element or map entry are storage
// details. Only the logical fields have Iceberg identities.
fn field_ids(
    field: &Type,
    repeated_parent: bool,
    leaf: &mut usize,
    selected: Option<&[usize]>,
) -> Option<FieldIds> {
    let info = field.get_basic_info();
    let mut children = Vec::new();
    if field.is_group() {
        for child in field.get_fields() {
            if let Some(node) = field_ids(
                child,
                matches!(
                    info.converted_type(),
                    ConvertedType::LIST | ConvertedType::MAP | ConvertedType::MAP_KEY_VALUE
                ),
                leaf,
                selected,
            ) {
                // Apply the Parquet LIST compatibility rules before projection.
                // Two-level groups are elements in their own right.
                let wrapper = child.is_group()
                    && child.get_basic_info().repetition() == Repetition::REPEATED
                    && match info.converted_type() {
                        ConvertedType::MAP | ConvertedType::MAP_KEY_VALUE => true,
                        ConvertedType::LIST => matches!(child.get_fields(), [item] if
                            item.get_basic_info().repetition() == Repetition::REPEATED ||
                            child.get_basic_info().converted_type()==ConvertedType::LIST ||
                            child.name()!="array" && child.name().strip_suffix("_tuple")!=Some(field.name())),
                        _ => false,
                    };
                if wrapper {
                    children.extend(node.children);
                } else {
                    children.push(node);
                }
            }
        }
        if children.is_empty() {
            return None;
        }
    } else {
        let i = *leaf;
        *leaf += 1;
        if selected.is_some_and(|indices| indices.binary_search(&i).is_err()) {
            return None;
        }
    }
    if !repeated_parent && info.repetition() == Repetition::REPEATED {
        children = vec![FieldIds { id: None, children }];
    }
    Some(FieldIds {
        id: info.has_id().then(|| info.id()),
        children,
    })
}

/// Only flat fields of the root have evidence.
fn root_field(path: &FieldPath) -> Option<FieldOrdinal> {
    if let [field] = path {
        Some(*field)
    } else {
        None
    }
}

impl File {
    pub(crate) fn new(footer: Arc<Footer>, selected: Option<&[usize]>) -> VortexResult<Arc<Self>> {
        let (mut groups, mut row_ends, mut rows) = (vec![], vec![], 0);
        let count = footer.index.as_ref().map_or_else(
            || footer.metadata.num_row_groups(),
            |index| index.rows.len(),
        );
        for ordinal in 0..count {
            let n = u64::try_from(match &footer.index {
                Some(index) => index.rows[ordinal],
                None => footer.metadata.row_group(ordinal).num_rows(),
            })
            .map_err(|_| vortex_err!("negative Parquet row count"))?;
            if n > 0 {
                rows += n;
                row_ends.push(rows);
                groups.push(ordinal);
            }
        }
        let projection = selected.map(|s| Projection::new(&footer, s)).transpose()?;
        let dtype = match &projection {
            Some(p) => arrow_schema_to_vortex_dtype(&p.schema, &footer.session)?,
            None => footer.schema.vortex_dtype().clone(),
        };
        let row_ends: Arc<[u64]> = row_ends.into();
        let groups: Arc<[usize]> = groups.into();
        Ok(Arc::new(File {
            zones: vec![OnceLock::new(); footer.schema.arrow_schema().fields().len()],
            footer,
            groups,
            row_ends,
            dtype,
            projection,
        }))
    }

    pub fn dtype(&self) -> &DType {
        &self.dtype
    }
    pub fn metadata(&self) -> &ParquetMetaData {
        &self.footer.metadata
    }
    pub fn row_ends(&self) -> &Arc<[u64]> {
        &self.row_ends
    }

    pub(crate) fn plan(self: Arc<Self>) -> VortexResult<Plan> {
        let groups = Arc::clone(&self);
        let children = move |group| groups.group(group);
        let plan = Plan::groups(self.dtype.clone(), Arc::clone(&self.row_ends), children)?;
        let schema = self.metadata().file_metadata().schema_descr().root_schema();
        let fields = schema.get_fields();
        let plan = if fields.iter().any(|f| has_ids(f)) {
            let identities = (0..self.dtype.as_struct_fields().nfields())
                .map(|i| {
                    let root = self.projection.as_ref().map_or(i, |p| p.roots[i]);
                    let mut leaf = self
                        .footer
                        .schema
                        .leaf_range(FieldOrdinal(root))
                        .vortex_expect("root field")
                        .start;
                    field_ids(
                        &fields[root],
                        false,
                        &mut leaf,
                        self.projection.as_ref().map(|p| p.leaves[i].as_slice()),
                    )
                    .unwrap_or_default()
                })
                .collect();
            plan.with_field_ids(identities)?
        } else {
            plan
        };
        Ok(plan.with_evidence(Evidence::Zones(Arc::new(move |path| {
            if self.groups.is_empty() {
                return None;
            }
            if let [field] = path {
                return self.zones(*field);
            }
            // Each non-repeated leaf has exactly one definition per root
            // row. Missing ancestors count as nulls and supply no extrema.
            let (top, rest) = path.split_first()?;
            let schema = self
                .projection
                .as_ref()
                .map_or_else(|| self.footer.schema.arrow_schema(), |p| &p.schema);
            let mut field = schema.fields().get(top.0)?;
            let mut dtype = self.dtype.as_struct_fields().field_by_index(top.0)?;
            let mut offset = 0;
            for part in rest {
                let arrow_schema::DataType::Struct(fields) = field.data_type() else {
                    return None;
                };
                offset += fields
                    .iter()
                    .take(part.0)
                    .map(|f| crate::shredded_pack::count_arrow_leaves(f.data_type()))
                    .sum::<usize>();
                field = fields.get(part.0)?;
                let child = dtype.as_struct_fields_opt()?.field_by_index(part.0)?;
                dtype = if dtype.is_nullable() {
                    child.as_nullable()
                } else {
                    child
                };
            }
            if field.data_type().is_nested() {
                return None;
            }
            let leaf = match &self.projection {
                Some(p) => *p.leaves.get(top.0)?.get(offset)?,
                None => self.footer.schema.leaf_range(*top)?.nth(offset)?,
            };
            let column = stats::Column::at(&self.footer, field, dtype, leaf).ok()?;
            Some(Cell::ready(
                stats::group_table(
                    &self.footer,
                    column,
                    Arc::clone(&self.row_ends),
                    &self.groups,
                )
                .ok()?
                .including_parent_nulls(),
            ))
        }))))
    }

    /// Statistics of every row group. They are in the footer, so there is nothing to load.
    pub fn zones(&self, field: FieldOrdinal) -> Option<Cell<ZoneTable>> {
        if self.groups.is_empty() {
            return None;
        }
        let field = self.scalar(field)?;
        Some(
            self.zones[field.0]
                .get_or_init(|| {
                    let ends = Arc::clone(&self.row_ends);
                    let ordinals = Arc::clone(&self.groups);
                    let footer = Arc::clone(&self.footer);
                    Cell::derived(Arc::clone(&footer.zones), field.0, move || {
                        stats::groups(&footer, field, Arc::clone(&ends), &ordinals)?
                            .ok_or_else(|| vortex_err!("missing column statistics"))
                    })
                })
                .clone(),
        )
    }

    fn scalar(&self, field: FieldOrdinal) -> Option<FieldOrdinal> {
        let i = match &self.projection {
            Some(p) => *p.roots.get(field.0)?,
            None => field.0,
        };
        let schema = self.footer.schema.arrow_schema();
        (!schema.fields().get(i)?.data_type().is_nested()).then_some(FieldOrdinal(i))
    }

    fn group(self: &Arc<Self>, group: usize) -> VortexResult<(Children, Vec<Evidence>)> {
        let file = Arc::clone(self);
        let fields =
            Children::typed(move |field, target| file.column(group, FieldOrdinal(field), target));
        // A parent concat can prune, but only here is delete visibility known.
        let file = Arc::clone(self);
        let zones = Evidence::Zones(Arc::new(move |path| {
            let table = file.zones(root_field(path)?)?;
            if file.groups.len() == 1 {
                return Some(table);
            }
            let rows = file.row_ends[group] - group.checked_sub(1).map_or(0, |i| file.row_ends[i]);
            let session = file.footer.session.clone();
            Some(Cell::zones(table, move |zones| {
                let mut ctx = session.create_execution_ctx();
                ZoneTable::from_zones(
                    zones.dtype().clone(),
                    [rows].into(),
                    &[zones.claim(group, &mut ctx)?],
                    &mut ctx,
                )
            }))
        }));
        let mut evidence = vec![zones];
        let ordinal = self.groups[group];
        let order = match &self.footer.index {
            Some(index) => index.order[ordinal].as_ref(),
            None => self.metadata().row_group(ordinal).sorting_columns(),
        };
        if let Some(order) = order {
            // Only the leading physical leaf independently orders rows.
            if let Some(key) = order.first().and_then(|key| {
                let leaf = usize::try_from(key.column_idx).ok()?;
                let schema = self.metadata().file_metadata().schema_descr();
                if leaf >= schema.num_columns() {
                    return None;
                }
                let column = schema.column(leaf);
                if !ParquetStatsExtractor::has_sound_bounds(
                    &self.footer.schema,
                    self.metadata(),
                    leaf,
                ) {
                    return None;
                }
                if column.path().parts().len() != 1 || column.max_rep_level() != 0 {
                    return None;
                }
                let original = schema.get_column_root_idx(leaf);
                let i = match &self.projection {
                    Some(p) => p.roots.iter().position(|r| *r == original)?,
                    None => original,
                };
                let dtype = self.dtype.as_struct_fields().field_by_index(i)?;
                let ordered = match &dtype {
                    DType::Utf8(_) | DType::Binary(_) | DType::Decimal(..) => true,
                    DType::Extension(ext) => matches!(
                        ext.metadata_opt::<AnyTemporal>(),
                        Some(TemporalMetadata::Date(_) | TemporalMetadata::Timestamp(..))
                    ),
                    _ => dtype.is_int(),
                };
                if !ordered {
                    return None;
                }
                Some(SortKey {
                    field: FieldOrdinal(i),
                    direction: if key.descending {
                        SortDirection::Descending
                    } else {
                        SortDirection::Ascending
                    },
                    nulls: Some(if key.nulls_first {
                        NullsOrder::First
                    } else {
                        NullsOrder::Last
                    }),
                    comparator: FloatOrder::TotalOrder,
                })
            }) {
                evidence.push(Evidence::Sorted(key));
            }
        }
        Ok((fields, evidence))
    }

    /// Direct typed decoding applies to scalar chunks. The plan maps structural fields.
    pub fn column(
        &self,
        group: usize,
        FieldOrdinal(field): FieldOrdinal,
        target: Option<&DType>,
    ) -> VortexResult<Arc<Plan<false>>> {
        let group = *self
            .groups
            .get(group)
            .ok_or_else(|| vortex_err!("missing group {group}"))?;
        let dtype = self
            .dtype
            .as_struct_fields()
            .field_by_index(field)
            .ok_or_else(|| vortex_err!("missing field {field}"))?;
        let original = self.projection.as_ref().map_or(field, |p| p.roots[field]);
        let leaves = self
            .footer
            .schema
            .leaf_range(FieldOrdinal(original))
            .vortex_expect("root field");
        let arrow = &self.footer.schema.arrow_schema().fields()[original];
        if arrow.data_type().is_nested() {
            return match &self.projection {
                Some(p) => nested::plan(
                    &self.footer,
                    group,
                    Arc::clone(&p.schema.fields()[field]),
                    dtype,
                    &p.leaves[field],
                ),
                None => nested::plan(
                    &self.footer,
                    group,
                    Arc::clone(arrow),
                    dtype,
                    &leaves.collect::<Vec<_>>(),
                ),
            };
        }
        vortex_ensure!(
            leaves.len() == 1,
            "invalid flat Parquet field {}",
            arrow.name()
        );
        column_chunk(&self.footer, group, original, leaves.start, dtype, target).map(Arc::new)
    }
}

/// What evidence and leaves share is declared by the plan of the chunk.
fn column_chunk(
    footer: &Arc<Footer>,
    group: usize,
    field: usize,
    leaf: usize,
    dtype: DType,
    target: Option<&DType>,
) -> VortexResult<Plan<false>> {
    let chunk = Arc::new(Chunk::try_new(footer, group, leaf, dtype, target)?);
    let index = footer.offsets(group, leaf)?;
    let refine = index
        .as_ref()
        .filter(|_| chunk.has_page_decoder())
        .map(|index| pages::refine(&chunk, index));
    let mut plan = chunk.holding(match (chunk.whole(), refine) {
        (Ok(plan), Some(refine)) => plan.with_refine(refine)?,
        // Too large for one read.
        (Err(_), Some(refine)) => Plan::unopened(chunk.rows, chunk.output.clone(), refine),
        (whole, None) => whole?,
    })?;
    if ParquetBloom::leaf(&footer.schema, FieldOrdinal(field)) == Some(leaf)
        && let Some(filter) = bloom(footer, group, leaf, chunk.rows, &chunk.dtype, &chunk.output)
    {
        plan = plan.with_evidence(filter);
    }
    let page_zones = index
        .as_ref()
        .map(|index| stats::pages(&chunk, FieldOrdinal(field), index))
        .transpose()?
        .flatten();
    if let (Some(zones), Some(index)) = (page_zones, index) {
        // Both the zones and the finer layout use these offsets.
        plan = plan
            .holding(&index)
            .with_evidence(Evidence::zones(zones.promote(&chunk.dtype, &chunk.output)));
    }
    Ok(plan)
}

#[derive(Debug)]
struct Bloom(Arc<Option<ParquetBloom>>);

impl Membership for Bloom {
    fn excludes(&self, clause: &MembershipClause) -> bool {
        self.0
            .as_ref()
            .as_ref()
            .is_some_and(|filter| filter.excludes(clause))
    }
}

/// One independently priced range covers the header and bitset.
pub(crate) fn bloom(
    footer: &Arc<Footer>,
    group: usize,
    leaf: usize,
    rows: u64,
    dtype: &DType,
    output: &DType,
) -> Option<Evidence> {
    let column = footer.column(group, leaf).ok()?;
    let start = u64::try_from(column.bloom_filter_offset()?).ok()?;
    let end = match column.bloom_filter_length() {
        Some(len) => start.checked_add(u64::try_from(len).ok()?)?,
        None => footer.next_section(start)?,
    };
    if end <= start || end > footer.len {
        return None;
    }
    let span = footer.need(&(start..end)).ok()?;
    let owner = Arc::clone(footer);
    let physical = dtype.clone();
    let session = footer.session.clone();
    let parsed = Cell::read(span, move |bytes| {
        let filter = ParquetBloom::decode(bytes, owner.column(group, leaf)?)?;
        Ok(Step::Ready(filter, bytes.len()))
    })
    .keyed_range::<ParquetBloom>(span, footer.ordinal(group, leaf));
    let cell = Cell::read(parsed, move |filter| {
        let table = ZoneTable::try_new(
            physical.clone(),
            [rows].into(),
            ZoneColumns::default(),
            &mut session.create_execution_ctx(),
        )?;
        Ok(Step::Ready(table.with_membership(Bloom(filter)), 0))
    });
    let cell = cell.promote(dtype, output);
    Some(Evidence::Membership(Arc::new(move |path| {
        path.is_empty().then(|| cell.clone())
    })))
}
