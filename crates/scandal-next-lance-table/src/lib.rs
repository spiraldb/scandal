//! A pinned Lance manifest as a lazy directory of fragments.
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
use scandal_next::fields::Path;
use scandal_next::plan::{Cell, Children, ColumnPlan, Directory, Object, Plan, Span, Step};
use scandal_next_lance::open_columns;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_expr::{Expression, col};
use vortex_session::VortexSession;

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
        let fields = Arc::clone(&ids);
        let session = session.clone();
        let object = Arc::new(object);
        let directory = Directory::lazy(dtype.clone(), fragments.len(), move |i| {
            let (fragments, fields, dtype) =
                (Arc::clone(&fragments), Arc::clone(&fields), dtype.clone());
            let (object, session) = (Arc::clone(&object), session.clone());
            Cell::read(Vec::<Span>::new(), move |_| {
                let plan = fragment(
                    &fragments[i],
                    Arc::clone(&fields),
                    &dtype,
                    &*object,
                    &session,
                )?;
                Ok(Step::Ready(Arc::new(plan), 0))
            })
        });
        Ok(Self {
            plan: Arc::new(directory),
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

fn fragment(
    fragment: &Fragment,
    ids: Arc<[i32]>,
    dtype: &DType,
    object: &impl Fn(&str) -> VortexResult<(u32, u64)>,
    session: &VortexSession,
) -> VortexResult<Plan> {
    vortex_ensure!(fragment.overlays.is_empty(), "Lance overlays unsupported");
    let rows = fragment
        .physical_rows
        .ok_or_else(|| vortex_err!("missing physical row count"))? as u64;
    vortex_ensure!(rows <= Directory::STRIDE, "too many fragment rows");
    let mut owners = HashMap::new();
    let mut held = vec![];
    // The files found here, by the numbers their spans use: a device reads them by name.
    let mut listed = vec![];
    let mut object = |path: String| -> VortexResult<(u32, u64)> {
        let (number, len) = object(&path)?;
        listed.push((
            number,
            Object {
                name: path.into_bytes(),
                revision: vec![],
            },
        ));
        Ok((number, len))
    };
    for data in &fragment.files {
        vortex_ensure!(
            data.base_id.is_none()
                && !data.path.contains('\\')
                && data
                    .path
                    .split('/')
                    .all(|part| !matches!(part, "" | "." | "..")),
            "invalid Lance data path"
        );
        vortex_ensure!(
            data.column_indices.len() >= data.fields.len(),
            "missing Lance column indices"
        );
        let (number, len) = object(format!("data/{}", data.path))?;
        let footer = open_columns(number, len, rows, session);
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
            Ok(deletes::cell(
                file,
                rows,
                Span {
                    object,
                    offset: 0,
                    len: u32::try_from(len)?,
                },
            ))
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
                Ok(Step::Ready(columns(index, &target)?, 0))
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
        Some(set) => Plan::deleting(Arc::new(plan), set)?,
        None => plan,
    };
    plan.with_objects(listed)
}
