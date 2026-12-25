//! Row groups and fields.

use std::sync::{Arc, OnceLock};

use scandal::plan::FieldOrdinal;
use scandal_next::condition::ZoneTable;
use scandal_next::plan::{Cell, Children, Evidence, Plan, Shape};
use vortex_array::dtype::DType;
use vortex_error::{VortexExpect, VortexResult, vortex_ensure, vortex_err};

use crate::chunk::Chunk;
use crate::footer::Footer;
use crate::membership::Membership;
use crate::pages;
use crate::stats;

/// Cells must be the same on every visit, so what holds them is built once and kept.
pub(crate) struct File {
    footer: Arc<Footer>,
    /// Row groups that have rows.
    groups: Vec<Group>,
    row_ends: Arc<[u64]>,
    zones: Box<[OnceLock<Option<Cell<ZoneTable>>>]>,
}

struct Group {
    ordinal: usize,
    fields: OnceLock<Box<[OnceLock<Field>]>>,
}

/// One column chunk.
#[derive(Clone)]
struct Field {
    plan: Arc<Plan>,
    chunk: Arc<Chunk>,
    page_zones: Option<Cell<ZoneTable>>,
}

impl File {
    pub fn plan(footer: Arc<Footer>) -> VortexResult<Arc<Plan>> {
        let (mut groups, mut row_ends, mut rows) = (vec![], vec![], 0);
        for (ordinal, group) in footer.metadata.row_groups().iter().enumerate() {
            let n = u64::try_from(group.num_rows()).map_err(|_| vortex_err!("negative Parquet row count"))?;
            if n > 0 {
                rows += n;
                row_ends.push(rows);
                groups.push(Group { ordinal, fields: OnceLock::new() });
            }
        }
        let dtype = footer.schema.vortex_dtype().clone();
        let zones = (0..footer.schema.num_roots()).map(|_| OnceLock::new()).collect();
        let file = Arc::new(File { footer, groups, row_ends: row_ends.into(), zones });
        let children = Arc::clone(&file);
        Ok(Arc::new(Plan {
            rows,
            dtype,
            shape: Some(Shape::Concat {
                row_ends: Arc::clone(&file.row_ends),
                children: Children::new(move |group| Ok(children.group(group))),
            }),
            evidence: vec![Evidence::Zones(Arc::new(move |field| file.zones(field)))],
            refine: None,
            deletes: None,
        }))
    }

    /// Statistics of every row group. They are in the footer, so there is nothing to load.
    fn zones(&self, field: FieldOrdinal) -> Option<Cell<ZoneTable>> {
        let build = || stats::groups(&self.footer, field, Arc::clone(&self.row_ends)).ok().flatten().map(Cell::ready);
        self.zones.get(field.0)?.get_or_init(build).clone()
    }

    fn group(self: &Arc<Self>, group: usize) -> Arc<Plan> {
        let rows = self.row_ends[group] - group.checked_sub(1).map_or(0, |before| self.row_ends[before]);
        let (fields, zones, chunks) = (Arc::clone(self), Arc::clone(self), Arc::clone(self));
        Arc::new(Plan {
            rows,
            dtype: self.footer.schema.vortex_dtype().clone(),
            shape: Some(Shape::Struct {
                fields: Children::new(move |field| Ok(fields.field(group, field)?.plan)),
            }),
            // An unsupported column fails when it is read, not when it is asked for evidence.
            evidence: vec![
                Evidence::Zones(Arc::new(move |field| zones.field(group, field.0).ok()?.page_zones)),
                Evidence::Index(Arc::new(Membership(move |field: FieldOrdinal| Some(chunks.field(group, field.0).ok()?.chunk)))),
            ],
            refine: None,
            deletes: None,
        })
    }

    fn field(&self, group: usize, field: usize) -> VortexResult<Field> {
        let group = &self.groups[group];
        let fields = group.fields.get_or_init(|| self.zones.iter().map(|_| OnceLock::new()).collect());
        if let Some(field) = fields[field].get() {
            return Ok(field.clone());
        }
        let built = Field::try_new(&self.footer, group.ordinal, field)?;
        // Whoever was first wins, so that everybody sees the same cells.
        Ok(fields[field].get_or_init(|| built).clone())
    }
}

impl Field {
    fn try_new(footer: &Arc<Footer>, group: usize, field: usize) -> VortexResult<Self> {
        let DType::Struct(fields, _) = footer.schema.vortex_dtype() else { unreachable!("a file is a struct") };
        let name = fields.names().get(field).vortex_expect("a field of the root");
        let dtype = fields.field_by_index(field).vortex_expect("a field of the root");
        let leaves = footer.schema.leaf_range(FieldOrdinal(field)).unwrap_or(0..0);
        vortex_ensure!(leaves.len() == 1 && !dtype.is_nested(), "Parquet column {name} is nested, which is not supported");
        let chunk = Arc::new(Chunk::try_new(footer, group, leaves.start, dtype)?);
        let index = pages::index(&chunk)?;
        let page_zones = index.as_ref().map(|index| stats::pages(&chunk, FieldOrdinal(field), index)).transpose()?.flatten();
        let refine = index.filter(|_| chunk.has_page_decoder()).map(|index| pages::refine(&chunk, FieldOrdinal(field), &index));
        let plan = Arc::new(Plan { refine, ..chunk.whole()? });
        Ok(Self { plan, chunk, page_zones })
    }
}
