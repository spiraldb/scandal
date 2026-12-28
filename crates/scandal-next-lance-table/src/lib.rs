//! A pinned Lance manifest as a lazy concatenation of fragments.
//!
//! The host pins paths and lengths. Looking one up must never open a file.
mod deletes;

use hashbrown::{HashMap, HashSet};
use std::sync::Arc;

use bytes::Buf;
use lance_table::feature_flags::ensure_can_read_manifest;
use lance_table::format::{Fragment, MAGIC, Manifest, pb};
use lance_table::io::deletion::relative_deletion_file_path;
use prost::Message;
use scandal::plan::FieldOrdinal;
use scandal_lance_file::schema_dtype;
use scandal_next::condition::{InclusiveUpper, Zone, ZoneTable};
use scandal_next::fields::Path;
use scandal_next::plan::{
    Cell, Children, ColumnPlan, Directory, Evidence, Object, Plan, Span, Step,
};
use scandal_next_lance::{Columns, open_columns};
use vortex_array::VortexSessionExecute;
use vortex_array::dtype::{DType, Nullability};
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_expr::{Expression, col};
use vortex_session::VortexSession;

type ObjectLookup = Arc<dyn Fn(&str) -> VortexResult<(u32, u64, Object)> + Send + Sync>;

/// A version's field IDs address both the query and the fragment mappings.
pub struct Table {
    pub plan: Arc<Plan>,
    ids: Arc<[i32]>,
}

impl Table {
    /// Decode one complete committed manifest, including its trailer.
    pub fn manifest(bytes: &[u8], version: u64) -> VortexResult<Manifest> {
        vortex_ensure!(
            bytes.len() >= 20 && bytes.ends_with(MAGIC),
            "invalid Lance manifest trailer"
        );
        let end = bytes.len() - 16;
        let start = usize::try_from((&bytes[end..]).get_u64_le())?;
        vortex_ensure!(start <= end - 4, "invalid Lance manifest offset");
        let mut message = &bytes[start..end];
        vortex_ensure!(
            message.get_u32_le() as usize == message.len(),
            "invalid manifest length"
        );
        let proto =
            pb::Manifest::decode(message).map_err(|e| vortex_err!("Lance manifest: {e}"))?;
        vortex_ensure!(proto.version == version, "Lance manifest version mismatch");
        // Lance computes cumulative live rows during conversion.
        let mut total = 0usize;
        for f in &proto.fragments {
            vortex_ensure!(
                f.deletion_file
                    .as_ref()
                    .is_none_or(|d| d.num_deleted_rows <= f.physical_rows),
                "invalid Lance deletion count"
            );
            total = total
                .checked_add(usize::try_from(f.physical_rows)?)
                .ok_or_else(|| vortex_err!("Lance row count overflow"))?;
        }
        Manifest::try_from(proto).map_err(|e| vortex_err!("Lance manifest: {e}"))
    }

    /// Resolve dataset-relative paths to (object number, byte length) from a pinned listing.
    pub fn new(
        manifest: &Manifest,
        dataset: &str,
        object: impl Fn(&str) -> VortexResult<(u32, u64)> + Send + Sync + 'static,
        session: &VortexSession,
    ) -> VortexResult<Self> {
        ensure_can_read_manifest(manifest).map_err(|e| vortex_err!("Lance manifest: {e}"))?;
        let fragments = Arc::clone(&manifest.fragments);
        vortex_ensure!(
            fragments.len() <= Directory::MAX_FILES,
            "too many Lance fragments"
        );
        let mut seen = HashSet::new();
        vortex_ensure!(
            fragments.iter().all(|f| seen.insert(f.id)),
            "duplicate Lance fragment"
        );
        vortex_ensure!(
            manifest.schema.fields.iter().all(|f| f.children.is_empty()),
            "expected flat Lance schema"
        );
        let dtype = schema_dtype(&manifest.schema)?;
        let ids: Arc<[_]> = manifest.schema.fields.iter().map(|f| f.id).collect();
        for f in fragments.iter() {
            if let Some(rows) = f.physical_rows {
                vortex_ensure!(rows as u64 <= Directory::STRIDE, "too many fragment rows");
                if rows > 0
                    && let Some(deleted) = f.deletion_file.as_ref().and_then(|d| d.num_deleted_rows)
                {
                    vortex_ensure!(deleted <= rows, "invalid Lance deletion count");
                }
            }
        }
        let fields = Arc::clone(&ids);
        let session = session.clone();
        vortex_ensure!(!dataset.is_empty(), "missing Lance dataset URI");
        let root = dataset.trim_end_matches('/').to_owned();
        let object: ObjectLookup = Arc::new(move |path| {
            let (number, len) = object(path)?;
            let name = format!("{root}/{path}").into_bytes();
            Ok((
                number,
                len,
                Object {
                    name,
                    revision: b"lance-table-immutable".to_vec(),
                },
            ))
        });
        let known: Option<Vec<u64>> = fragments
            .iter()
            .map(|f| f.physical_rows.filter(|&n| n > 0).map(|n| n as u64))
            .collect();
        let plan = if let Some(counts) = known {
            let mut ends = Vec::with_capacity(counts.len());
            let mut total = 0u64;
            for rows in counts {
                total = total
                    .checked_add(rows)
                    .ok_or_else(|| vortex_err!("Lance row count overflow"))?;
                ends.push(total);
            }
            Plan::lazy(dtype.clone(), ends.into(), move |i| {
                let rows = fragments[i].physical_rows.unwrap_or(0) as u64;
                let plan = fragment(
                    &fragments[i],
                    rows,
                    None,
                    Arc::clone(&fields),
                    &dtype,
                    &object,
                    &session,
                )?;
                Ok(Arc::new(plan))
            })?
        } else {
            let ends = Directory::row_ends(fragments.len());
            Plan::lazy(dtype.clone(), ends, move |i| {
                unopened_fragment(
                    &fragments[i],
                    Arc::clone(&fields),
                    dtype.clone(),
                    Arc::clone(&object),
                    session.clone(),
                )
                .map(Arc::new)
            })?
        };
        Ok(Self {
            plan: Arc::new(plan),
            ids,
        })
    }

    fn ordinal(&self, id: i32) -> VortexResult<usize> {
        self.ids
            .iter()
            .position(|&field| field == id)
            .ok_or_else(|| vortex_err!("unknown Lance field {id}"))
    }

    pub fn projection(&self, ids: &[i32]) -> VortexResult<Vec<Path>> {
        ids.iter()
            .map(|&id| Ok(FieldOrdinal(self.ordinal(id)?).into()))
            .collect()
    }

    /// A column expression for use in a scan condition.
    pub fn column(&self, id: i32) -> VortexResult<Expression> {
        let index = self.ordinal(id)?;
        let name = self
            .plan
            .dtype()
            .as_struct_fields_opt()
            .and_then(|s| s.field_name(index).cloned())
            .ok_or_else(|| vortex_err!("no name for Lance field {id}"))?;
        Ok(col(name))
    }
}

fn valid_data_path(path: &str) -> bool {
    !path.contains('\\') && path.split('/').all(|part| !matches!(part, "" | "." | ".."))
}

fn unopened_fragment(
    frag: &Fragment,
    ids: Arc<[i32]>,
    dtype: DType,
    object: ObjectLookup,
    session: VortexSession,
) -> VortexResult<Plan> {
    let known = frag.physical_rows.filter(|&n| n > 0);
    let mut sources = vec![];
    let probe = if known.is_some() {
        None
    } else {
        let first = frag
            .files
            .first()
            .ok_or_else(|| vortex_err!("missing physical row count"))?;
        vortex_ensure!(
            first.base_id.is_none() && valid_data_path(&first.path),
            "invalid Lance data path"
        );
        let path = format!("data/{}", first.path);
        let (number, len, source) = object(&path)?;
        sources.push((number, source));
        Some(open_columns(number, len, &session))
    };
    let frag = frag.clone();
    let schema = dtype.clone();
    let refine = Cell::read(probe, move |probed| {
        let rows = probed
            .as_ref()
            .map_or(known.unwrap_or_default() as u64, |p| p.0);
        let plan = fragment(
            &frag,
            rows,
            probed.map(|p| Cell::ready(p.as_ref().clone())),
            Arc::clone(&ids),
            &schema,
            &object,
            &session,
        )?;
        Ok(Step::Ready(Arc::new(plan), 0))
    });
    Plan::unopened(Directory::STRIDE, dtype, refine).with_objects(sources)
}

fn fragment(
    fragment: &Fragment,
    rows: u64,
    mut probe: Option<Cell<Columns>>,
    ids: Arc<[i32]>,
    dtype: &DType,
    object: &ObjectLookup,
    session: &VortexSession,
) -> VortexResult<Plan> {
    vortex_ensure!(fragment.overlays.is_empty(), "Lance overlays unsupported");
    vortex_ensure!(rows <= Directory::STRIDE, "too many fragment rows");
    let mut owners = HashMap::new();
    let mut held = vec![];
    // The files found here, by the numbers their spans use: a device reads them by name.
    let mut listed = vec![];
    let mut object = |path: String| -> VortexResult<(u32, u64)> {
        let (number, len, source) = object(&path)?;
        listed.push((number, source));
        Ok((number, len))
    };
    for data in &fragment.files {
        vortex_ensure!(
            data.base_id.is_none() && valid_data_path(&data.path),
            "invalid Lance data path"
        );
        vortex_ensure!(
            data.column_indices.len() >= data.fields.len(),
            "missing Lance column indices"
        );
        let (number, len) = object(format!("data/{}", data.path))?;
        let footer = probe
            .take()
            .unwrap_or_else(|| open_columns(number, len, session));
        for (&id, &index) in data.fields.iter().zip(data.column_indices.iter()) {
            if id >= 0 {
                vortex_ensure!(
                    owners.insert(id, (footer.clone(), index)).is_none(),
                    "duplicate Lance field {id}"
                );
            }
        }
        held.push(footer);
    }
    let deletes = fragment
        .deletion_file
        .as_ref()
        .map(|file| -> VortexResult<_> {
            vortex_ensure!(file.base_id.is_none(), "external deletion base unsupported");
            let (object, len) = object(relative_deletion_file_path(fragment.id, file))?;
            let set = deletes::cell(
                file,
                rows,
                Span {
                    object,
                    offset: 0,
                    len: u32::try_from(len)?,
                },
            );
            let mut flags = ColumnPlan::flags(rows, set);
            if rows > 0
                && let Some(deleted) = file.num_deleted_rows
            {
                let deleted = deleted as u64;
                vortex_ensure!(deleted <= rows, "invalid Lance deletion count");
                let min = deleted == rows;
                let max = deleted > 0;
                let zone = Zone {
                    min: Some(min.into()),
                    upper: Some(InclusiveUpper(max.into())),
                    min_exact: true,
                    max_exact: true,
                    null_count: Some(0),
                    sum: Some(deleted.into()),
                    ..Zone::default()
                };
                let table = ZoneTable::from_zones(
                    DType::Bool(Nullability::NonNullable),
                    [rows].into(),
                    &[zone],
                    &mut session.create_execution_ctx(),
                )?;
                flags = flags.with_evidence(Evidence::zones(Cell::ready(table)));
            }
            Ok(flags)
        })
        .transpose()?;
    let schema = dtype.clone();
    let fields = Children::new(move |ordinal| {
        let id = ids
            .get(ordinal)
            .ok_or_else(|| vortex_err!("no Lance field {ordinal}"))?;
        let ty = schema
            .as_struct_fields_opt()
            .and_then(|s| s.field_by_index(ordinal))
            .ok_or_else(|| vortex_err!("missing type for field {id}"))?;
        let plan = if let Some((footer, index)) = owners.get(id) {
            let index = usize::try_from(*index)?;
            let target = ty.clone();
            let refine = Cell::read(footer.clone(), move |columns| {
                vortex_ensure!(
                    columns.0 == rows,
                    "Lance fragment and file row counts differ"
                );
                Ok(Step::Ready((columns.1)(index, &target)?, 0))
            });
            Plan::unopened(rows, ty, refine)
        } else {
            vortex_ensure!(ty.is_nullable(), "missing required Lance field {id}");
            ColumnPlan::constant(rows, Scalar::null(ty))
        };
        Ok(Arc::new(plan))
    });
    let plan = held
        .iter()
        .fold(Plan::group(rows, dtype.clone(), fields)?, |plan, footer| {
            plan.holding(footer)
        });
    let plan = match deletes {
        Some(flags) => Plan::deletes(Arc::new(plan), Arc::new(flags))?,
        None => plan,
    };
    plan.with_objects(listed)
}
