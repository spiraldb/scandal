//! A pinned Lance manifest as a lazy concatenation of fragments.
//!
//! The root names every immutable object. Fragments share the opening recipe for each file.
#[path = "../../delete_flags.rs"]
mod delete_flags;
mod deletes;
mod open;
pub use open::Lance;

use hashbrown::{HashMap, HashSet};
use std::path::Path as FilePath;
use std::sync::{Arc, OnceLock};

use arrow_schema::{Schema, ffi::FFI_ArrowSchema};
use bytes::Buf;
use lance_table::feature_flags::ensure_can_read_manifest;
use lance_table::format::{Fragment, MAGIC, Manifest, pb};
use lance_table::io::deletion::relative_deletion_file_path;
use prost::Message;
use scandal_next::fields::Path;
use scandal_next::format::{Cardinality, FileFormat, Formats};
use scandal_next::kernel::RowSet;
use scandal_next::plan::FieldOrdinal;
use scandal_next::plan::{Cell, Children, ColumnPlan, Count, Directory, Object, Plan, Span, Step};
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_arrow::ArrowSessionExt;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_expr::{Expression, col};
use vortex_session::VortexSession;

struct Data {
    reader: Arc<dyn FileFormat>,
    tail: Span,
    footer: OnceLock<Cell<Arc<Plan>>>,
}

impl Data {
    fn footer(&self, session: &VortexSession) -> Cell<Arc<Plan>> {
        self.footer
            .get_or_init(|| self.reader.open(self.tail, session))
            .clone()
    }
}

#[derive(Default)]
struct Files {
    data: HashMap<String, Data>,
    deletes: HashMap<u64, Cell<RowSet>>,
}

/// A version's field IDs address both the query and the fragment mappings.
pub struct Table {
    pub plan: Arc<Plan>,
    ids: Arc<[i32]>,
    count: Option<Cardinality>,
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
    pub fn with_formats(
        manifest: &Manifest,
        dataset: &str,
        object: impl Fn(&str) -> VortexResult<(u32, u64)>,
        session: &VortexSession,
        link: scandal_next::scan::LinkEstimate,
        formats: Formats,
    ) -> VortexResult<Self> {
        formats.validate()?;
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
        manifest
            .schema
            .validate()
            .map_err(|e| vortex_err!("Lance schema: {e}"))?;
        let schema = arrow_schema58::Schema::from(&manifest.schema);
        let ffi = arrow_schema58::ffi::FFI_ArrowSchema::try_from(&schema)
            .map_err(|e| vortex_err!("Lance schema: {e}"))?;
        // SAFETY: Both releases implement ArrowSchema's stable C ABI. The
        // descriptor moves once and keeps its original release callback.
        let ffi = unsafe {
            std::mem::transmute::<arrow_schema58::ffi::FFI_ArrowSchema, FFI_ArrowSchema>(ffi)
        };
        let dtype = session
            .arrow()
            .from_arrow_schema(&Schema::try_from(&ffi)?)?;
        let ids: Arc<[_]> = manifest.schema.fields.iter().map(|f| f.id).collect();
        // Legacy fragments without physical counts need reserved address slots.
        // Every known fragment still contributes its own manifest facts.
        let compact = fragments.iter().all(|f| f.physical_rows.unwrap_or(0) > 0);
        let mut counts = Vec::with_capacity(fragments.len());
        let mut ends = Vec::with_capacity(fragments.len());
        let mut end = 0;
        vortex_ensure!(!dataset.is_empty(), "missing Lance dataset URI");
        let root = dataset.trim_end_matches('/');
        let file_count = fragments.iter().map(|f| f.files.len()).sum();
        let mut objects = vec![];
        let mut pin = |path: &str| -> VortexResult<Span> {
            let (number, len) = object(path)?;
            vortex_ensure!(len > 0, "missing length for {path}");
            objects.push((number, immutable(format!("{root}/{path}").into_bytes())));
            Ok(Span::first(number, len, file_count, link))
        };
        let mut files = Files::default();
        for f in fragments.iter() {
            let rows = f.physical_rows.filter(|&n| n > 0).map(|n| n as u64);
            let limit = rows.unwrap_or(Directory::STRIDE);
            vortex_ensure!(limit <= Directory::STRIDE, "too many fragment rows");
            let mut count = rows.map_or_else(|| Count::unknown(limit), Count::new);
            for file in &f.files {
                vortex_ensure!(
                    file.base_id.is_none() && valid_data_path(&file.path),
                    "invalid Lance data path"
                );
                let reader = data_format(&formats, &file.path)?;
                count = count.file(reader.as_ref());
                if !files.data.contains_key(&file.path) {
                    let tail = pin(&format!("data/{}", file.path))?;
                    files.data.insert(
                        file.path.clone(),
                        Data {
                            reader,
                            tail,
                            footer: OnceLock::new(),
                        },
                    );
                }
            }
            if let Some(file) = &f.deletion_file {
                vortex_ensure!(file.base_id.is_none(), "external deletion base unsupported");
                let tail = pin(&relative_deletion_file_path(f.id, file))?;
                files
                    .deletes
                    .insert(f.id, deletes::cell(file, tail, &formats, session)?);
                let deleted = file.num_deleted_rows.map(|n| n as u64);
                vortex_ensure!(
                    deleted.is_none_or(|n| n <= limit),
                    "invalid Lance deletion count"
                );
                count = count.deleting(deleted.unwrap_or(0), deleted.unwrap_or(limit));
            }
            counts.push(count);
            end += if compact { limit } else { Directory::STRIDE };
            ends.push(end);
        }
        let fields = Arc::clone(&ids);
        let recipes = session.clone();
        let files = Arc::new(files);
        let plan = Plan::lazy(dtype.clone(), ends.into(), move |i| {
            let ids = Arc::clone(&fields);
            if compact {
                fragment(&fragments[i], None, ids, &dtype, &files, &recipes)
            } else {
                unopened_fragment(
                    &fragments[i],
                    ids,
                    dtype.clone(),
                    Arc::clone(&files),
                    recipes.clone(),
                )
            }
            .map(Arc::new)
        })?;
        let plan = plan.with_counts(counts)?.with_objects(objects)?;
        Ok(Self {
            count: plan.cardinality(session),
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

fn immutable(name: Vec<u8>) -> Object {
    Object {
        name,
        revision: b"lance-table-immutable".to_vec(),
    }
}

fn valid_data_path(path: &str) -> bool {
    !path.contains('\\') && path.split('/').all(|part| !matches!(part, "" | "." | ".."))
}

// Lance manifests declare column positions and use the file suffix for
// storage. A path without a suffix denotes a native Lance data file.
fn data_format(formats: &Formats, path: &str) -> VortexResult<Arc<dyn FileFormat>> {
    let path = FilePath::new(path);
    if path.extension().is_none() {
        formats.named("lance")
    } else {
        formats
            .of(path)
            .ok_or_else(|| vortex_err!("unregistered Lance data file {}", path.display()))
    }
}

fn unopened_fragment(
    frag: &Fragment,
    ids: Arc<[i32]>,
    dtype: DType,
    files: Arc<Files>,
    session: VortexSession,
) -> VortexResult<Plan> {
    let known = frag.physical_rows.filter(|&n| n > 0);
    let probe = if known.is_some() {
        None
    } else {
        let first = frag
            .files
            .first()
            .ok_or_else(|| vortex_err!("missing physical row count"))?;
        Some(files.data[&first.path].footer(&session))
    };
    let frag = frag.clone();
    let schema = dtype.clone();
    let refine = Cell::read(probe, move |probed| {
        let plan = fragment(
            &frag,
            probed.map(|p| Arc::clone(p.as_ref())),
            Arc::clone(&ids),
            &schema,
            &files,
            &session,
        )?;
        Ok(Step::Ready(Arc::new(plan), 0))
    });
    Ok(Plan::unopened(Directory::STRIDE, dtype, refine))
}

fn fragment(
    fragment: &Fragment,
    mut probe: Option<Arc<Plan>>,
    ids: Arc<[i32]>,
    dtype: &DType,
    files: &Files,
    session: &VortexSession,
) -> VortexResult<Plan> {
    let rows = probe.as_ref().map_or_else(
        || fragment.physical_rows.unwrap_or_default() as u64,
        |p| p.rows(),
    );
    vortex_ensure!(fragment.overlays.is_empty(), "Lance overlays unsupported");
    vortex_ensure!(rows <= Directory::STRIDE, "too many fragment rows");
    let mut owners = HashMap::new();
    let mut held = vec![];
    let mut visibility = vec![];
    for data in &fragment.files {
        vortex_ensure!(
            data.column_indices.len() >= data.fields.len(),
            "missing Lance column indices"
        );
        let file = &files.data[&data.path];
        let footer = probe
            .take()
            .map_or_else(|| file.footer(session), Cell::ready);
        if !file.reader.dense() {
            visibility.push(footer.clone());
        }
        for (&id, &index) in data.fields.iter().zip(data.column_indices.iter()) {
            if id >= 0 && index != -1 {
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
            let set = deletes::checked(
                files.deletes[&fragment.id].clone(),
                file.num_deleted_rows,
                rows,
            );
            delete_flags::flags(rows, set, file.num_deleted_rows.map(|n| n as u64), session)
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
                    columns.rows() == rows,
                    "Lance fragment and file row counts differ"
                );
                Ok(Step::Ready(columns.physical_column(index, &target)?, 0))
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
    if visibility.is_empty() {
        return Ok(plan);
    }
    // A file-local tombstone hides the row in all sibling files, including
    // when the query uses no value from the file carrying the tombstone.
    let plan = Arc::new(plan);
    let refine = Cell::read(visibility, move |files| {
        let mut group = Arc::clone(&plan);
        for file in files {
            group = group.with_file_deletes(&file)?;
        }
        Ok(Step::Ready(group, 0))
    });
    Ok(Plan::unopened(rows, dtype.clone(), refine))
}
