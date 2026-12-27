//! Row groups and fields.

use std::sync::Arc;

use arrow_schema::SchemaRef;
use parquet::arrow::{ProjectionMask, parquet_to_arrow_schema_by_columns};
use parquet::file::metadata::ParquetMetaData;
use scandal::compile::MembershipClause;
use scandal::plan::FieldOrdinal;
use scandal_next::condition::{Membership, ZoneColumns, ZoneTable};
use scandal_next::plan::{
    Cell, Children, Evidence, FieldPath, FloatOrder, NullsOrder, Plan, SortDirection, SortKey, Step,
};
use scandal_parquet::ParquetBloom;
use scandal_parquet::metadata::arrow_schema_to_vortex_dtype;
use vortex_array::VortexSessionExecute;
use vortex_array::dtype::DType;
use vortex_error::{VortexExpect, VortexResult, vortex_ensure, vortex_err};

use crate::chunk::Chunk;
use crate::footer::Footer;
use crate::nested;
use crate::pages;
use crate::stats;

type ChunkReader =
    fn(&Arc<Footer>, usize, usize, usize, DType, Option<&DType>) -> VortexResult<Plan<false>>;

/// Physical row groups and fields available to a table binding.
pub struct File {
    footer: Arc<Footer>,
    dtype: DType,
    projection: Option<Projection>,
    /// Whether lists of plain values are planned as their offsets and their elements.
    apart: bool,
    /// Row groups that have rows.
    groups: Arc<[usize]>,
    zones: Vec<Option<Cell<ZoneTable>>>,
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

/// Only flat fields of the root have evidence.
fn root_field(path: &FieldPath) -> Option<FieldOrdinal> {
    if let [field] = path {
        Some(*field)
    } else {
        None
    }
}

impl File {
    pub(crate) fn new(
        footer: Arc<Footer>,
        selected: Option<&[usize]>,
        apart: bool,
    ) -> VortexResult<Arc<Self>> {
        let (mut groups, mut row_ends, mut rows) = (vec![], vec![], 0);
        for (ordinal, group) in footer.metadata.row_groups().iter().enumerate() {
            let n = u64::try_from(group.num_rows())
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
        let metadata = Cell::ready(Arc::clone(&footer));
        let zones = footer
            .schema
            .arrow_schema()
            .fields()
            .iter()
            .enumerate()
            .map(|(i, field)| {
                if field.data_type().is_nested() {
                    return None;
                }
                let ends = Arc::clone(&row_ends);
                let ordinals = Arc::clone(&groups);
                Some(Cell::zones(metadata.clone(), move |footer| {
                    stats::groups(footer, FieldOrdinal(i), Arc::clone(&ends), &ordinals)?
                        .ok_or_else(|| vortex_err!("missing column statistics"))
                }))
            })
            .collect();
        Ok(Arc::new(File {
            footer,
            groups,
            row_ends,
            dtype,
            projection,
            apart,
            zones,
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
        self.plan_with(column_chunk)
    }

    pub(crate) fn plan_with(self: Arc<Self>, reader: ChunkReader) -> VortexResult<Plan> {
        let groups = Arc::clone(&self);
        let children = move |group| groups.group(group, reader);
        let plan = Plan::groups(self.dtype.clone(), Arc::clone(&self.row_ends), children)?;
        Ok(plan.with_evidence(Evidence::Zones(Arc::new(move |path| {
            self.zones(root_field(path)?)
        }))))
    }

    /// Statistics of every row group. They are in the footer, so there is nothing to load.
    pub fn zones(&self, field: FieldOrdinal) -> Option<Cell<ZoneTable>> {
        let field = match &self.projection {
            Some(p) => FieldOrdinal(*p.roots.get(field.0)?),
            None => field,
        };
        self.zones.get(field.0)?.clone()
    }

    fn group(
        self: &Arc<Self>,
        group: usize,
        reader: ChunkReader,
    ) -> VortexResult<(Children, Vec<Evidence>)> {
        let rows = self.row_ends[group]
            - group
                .checked_sub(1)
                .map_or(0, |before| self.row_ends[before]);
        let file = Arc::clone(self);
        let fields =
            Children::new(move |field| file.column_with(group, FieldOrdinal(field), None, reader));
        // A parent concat can prune, but only here is delete visibility known.
        let file = Arc::clone(self);
        let zones = Evidence::Zones(Arc::new(move |path| {
            let field = root_field(path)?;
            let field = match &file.projection {
                Some(p) => FieldOrdinal(*p.roots.get(field.0)?),
                None => field,
            };
            file.zones.get(field.0)?.as_ref()?;
            let ordinal = file.groups[group];
            Some(Cell::zones(
                Cell::ready(Arc::clone(&file.footer)),
                move |footer| {
                    stats::groups(footer, field, [rows].into(), &[ordinal])?
                        .ok_or_else(|| vortex_err!("missing column statistics"))
                },
            ))
        }));
        let mut evidence = vec![zones];
        let metadata = self.metadata().row_group(self.groups[group]);
        if let Some(order) = metadata.sorting_columns() {
            // SortingColumn numbers physical leaves. A missing component
            // ends the prefix, even if later components survive projection.
            let keys: Vec<_> = order
                .iter()
                .map_while(|key| {
                    let leaf = usize::try_from(key.column_idx).ok()?;
                    let schema = self.metadata().file_metadata().schema_descr();
                    if leaf >= schema.num_columns() {
                        return None;
                    }
                    let column = schema.column(leaf);
                    if column.path().parts().len() != 1 || column.max_rep_level() != 0 {
                        return None;
                    }
                    let original = schema.get_column_root_idx(leaf);
                    let i = match &self.projection {
                        Some(p) => p.roots.iter().position(|r| *r == original)?,
                        None => original,
                    };
                    let dtype = self.dtype.as_struct_fields().field_by_index(i)?;
                    if !dtype.is_int() && !matches!(dtype, DType::Utf8(_) | DType::Binary(_)) {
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
                })
                .collect();
            if !keys.is_empty() {
                evidence.push(Evidence::Sorted(keys.into()));
            }
        }
        Ok((fields, evidence))
    }

    /// A table may promote flat values after decoding. Pruning bounds stay in the physical domain.
    pub fn column(
        &self,
        group: usize,
        FieldOrdinal(field): FieldOrdinal,
        target: Option<&DType>,
    ) -> VortexResult<Arc<Plan<false>>> {
        self.column_with(group, FieldOrdinal(field), target, column_chunk)
    }

    fn column_with(
        &self,
        group: usize,
        FieldOrdinal(field): FieldOrdinal,
        target: Option<&DType>,
        reader: ChunkReader,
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
            vortex_ensure!(
                target.is_none_or(|target| &dtype == target),
                "nested Parquet promotion unsupported"
            );
            return match &self.projection {
                Some(p) => nested::plan(
                    &self.footer,
                    group,
                    Arc::clone(&p.schema.fields()[field]),
                    dtype,
                    &p.leaves[field],
                    self.apart,
                ),
                None => nested::plan(
                    &self.footer,
                    group,
                    Arc::clone(arrow),
                    dtype,
                    &leaves.collect::<Vec<_>>(),
                    self.apart,
                ),
            }
            .map(Arc::new);
        }
        vortex_ensure!(
            leaves.len() == 1,
            "invalid flat Parquet field {}",
            arrow.name()
        );
        reader(&self.footer, group, original, leaves.start, dtype, target).map(Arc::new)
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
    let index = pages::index(&chunk)?;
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
    if let Some(index) = &index {
        plan = plan.holding(index);
    }
    if chunk.dtype == chunk.output {
        if let Some(filter) = bloom(&chunk, FieldOrdinal(field)) {
            plan = plan.with_evidence(Evidence::Membership(Arc::new(move |path| {
                path.is_empty().then(|| filter.clone())
            })));
        }
        let page_zones = index
            .as_ref()
            .map(|index| stats::pages(&chunk, FieldOrdinal(field), index))
            .transpose()?
            .flatten();
        if let Some(zones) = page_zones {
            plan = plan.with_evidence(Evidence::zones(zones));
        }
    }
    Ok(plan)
}

#[derive(Debug)]
struct Bloom(ParquetBloom);

impl Membership for Bloom {
    fn excludes(&self, clause: &MembershipClause) -> bool {
        self.0.excludes(clause)
    }
}

/// A length in the footer lets this index be priced independently of the chunk.
fn bloom(chunk: &Chunk, field: FieldOrdinal) -> Option<Cell<ZoneTable>> {
    let footer = &chunk.footer;
    let column = footer.metadata.row_group(chunk.group).column(chunk.leaf);
    let start = u64::try_from(column.bloom_filter_offset()?).ok()?;
    let len = u64::try_from(column.bloom_filter_length()?).ok()?;
    let end = start.checked_add(len)?;
    if len == 0 || end > footer.len || ParquetBloom::leaf(&footer.schema, field)? != chunk.leaf {
        return None;
    }
    let span = footer.need(&(start..end)).ok()?;
    let descriptor = column.column_descr_ptr();
    let dtype = chunk.dtype.clone();
    let rows = chunk.rows;
    let session = footer.session.clone();
    Some(Cell::read(span, move |bytes| {
        let filter = ParquetBloom::decode(bytes, Arc::clone(&descriptor))?;
        let table = ZoneTable::try_new(
            dtype.clone(),
            [rows].into(),
            ZoneColumns::default(),
            &mut session.create_execution_ctx(),
        )?;
        Ok(Step::Ready(
            table.with_membership(Bloom(filter)),
            bytes.len(),
        ))
    }))
}
