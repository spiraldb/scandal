//! The three layers above a data directory. Only metadata is needed for binding.
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::locations::IcebergLocations;
use scandal_next::condition::{Conditions, Zone};
use scandal_next::format::Formats;
use scandal_next::plan::{Cell, Plan, Span, Step};
use vortex_array::ExecutionCtx;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_session::VortexSession;

use crate::metadata::{Manifest, SelectedSnapshot, SnapshotSelector, TableMetadata};

/// Numeric Hadoop or UUID metadata names. Never choose between competing
/// commits of the same version by UUID order.
pub fn latest(paths: impl IntoIterator<Item = String>, hint: Option<u64>) -> VortexResult<String> {
    let mut versions = BTreeMap::new();
    for path in paths {
        let name = path.rsplit('/').next().unwrap_or_default();
        let Some(stem) = name.trim_end_matches(".gz").strip_suffix(".metadata.json") else {
            continue;
        };
        let number = stem
            .trim_end_matches(".gz")
            .split('-')
            .next()
            .unwrap_or_default();
        if let Ok(v) = number.trim_start_matches('v').parse::<u64>() {
            if hint.is_some_and(|h| h != v) {
                continue;
            }
            versions
                .entry(v)
                .and_modify(|x| *x = None)
                .or_insert(Some(path));
        }
    }
    versions
        .pop_last()
        .and_then(|(_, path)| path)
        .ok_or_else(|| vortex_err!("no unique latest Iceberg metadata file"))
}

pub fn hint(size: u64) -> VortexResult<Cell<u64>> {
    Ok(Cell::read(span(0, size)?, |bytes| {
        let value = std::str::from_utf8(bytes)
            .ok()
            .and_then(|s| s.trim().trim_start_matches('v').parse().ok())
            .ok_or_else(|| vortex_err!("invalid Iceberg version-hint.text"))?;
        Ok(Step::Ready(value, 0))
    })
    .keyed::<Selector>(0, size, 0))
}

#[derive(Clone, Default)]
pub enum Selector {
    #[default]
    Current,
    Id(i64),
    Ref(String),
    Timestamp(i64),
}

impl Selector {
    pub fn parse(kind: &str, value: &str) -> VortexResult<Self> {
        Ok(match kind {
            "snapshot_id" => Self::Id(
                value
                    .parse()
                    .map_err(|_| vortex_err!("invalid snapshot_id"))?,
            ),
            "ref" => Self::Ref(value.to_owned()),
            "timestamp" => Self::Timestamp(
                value
                    .parse()
                    .map_err(|_| vortex_err!("expected timestamp in milliseconds"))?,
            ),
            _ => vortex_bail!("expected snapshot_id, ref or timestamp"),
        })
    }
}

#[derive(Clone)]
pub struct Table {
    pub dtype: DType,
    pub list: Option<String>,
    selected: Option<SelectedSnapshot>,
    base: String,
}

// Snapshot entries cannot redirect a remote reader to another store or
// a local file. Keep the original names for matching position deletes.
fn resolve(base: &str, path: &str) -> VortexResult<String> {
    let remote = |s: &str| s.contains("://") && !s.starts_with("file:");
    if path.starts_with("file:") || path.contains("://") {
        if remote(base) || remote(path) {
            IcebergLocations::new(base)?.path(path)?;
        } else {
            IcebergLocations::new(path)?.path(path)?;
        }
        return Ok(path.to_owned());
    }
    IcebergLocations::new("")?.path(path)?;
    if path.starts_with('/') && remote(base) {
        vortex_bail!("absolute local path in remote Iceberg table")
    }
    Ok(if base.is_empty() || path.starts_with('/') {
        path.into()
    } else {
        format!("{base}/{path}")
    })
}

fn span(i: usize, size: u64) -> VortexResult<Span> {
    Ok(Span {
        object: i.try_into()?,
        offset: 0,
        len: size.try_into()?,
    })
}

pub fn metadata(
    path: &str,
    size: u64,
    selector: Selector,
    session: &VortexSession,
) -> VortexResult<Cell<Table>> {
    let base = path
        .rsplit_once('/')
        .map_or("", |(base, _)| base)
        .to_owned();
    let session = session.clone();
    // Selector and session belong to the binding, only the decoded JSON is shared.
    let json = Cell::read(span(0, size)?, |bytes| {
        Ok(Step::Ready(TableMetadata::parse(bytes)?, bytes.len()))
    })
    .keyed::<TableMetadata>(0, size, 0);
    Ok(Cell::read(json, move |meta| {
        let selected = match &selector {
            Selector::Current if !meta.has_current_snapshot() => None,
            Selector::Ref(name) if name == "main" && !meta.has_current_snapshot() => None,
            Selector::Current => Some(meta.select(SnapshotSelector::Current)?),
            Selector::Id(id) => Some(meta.select(SnapshotSelector::Id(*id))?),
            Selector::Ref(name) => Some(meta.select(SnapshotSelector::Ref(name))?),
            Selector::Timestamp(ms) => Some(meta.as_of(*ms)?),
        };
        let schema = match &selected {
            Some(s) => &s.schema,
            None => meta.current_schema()?,
        };
        let dtype = schema.evolution(&session)?.table_dtype().clone();
        let list = selected
            .as_ref()
            .map(|s| resolve(&base, &s.manifest_list))
            .transpose()?;
        Ok(Step::Ready(
            Table {
                dtype,
                list,
                selected,
                base: base.clone(),
            },
            0,
        ))
    }))
}

pub struct Listing {
    pub paths: Vec<String>,
    pub directory: Cell<Arc<Plan>>,
}

impl Table {
    /// Available before reading the manifest list. Delete records need not be unique.
    pub fn estimated_rows(&self) -> Option<u64> {
        self.selected.as_ref()?.estimated_rows
    }

    pub fn manifests_with_link(
        &self,
        size: u64,
        filter: Option<&BoundExpression>,
        session: &VortexSession,
        link: scandal_next::scan::LinkEstimate,
        formats: Formats,
    ) -> VortexResult<Cell<Listing>> {
        let snapshot = self
            .selected
            .clone()
            .ok_or_else(|| vortex_err!("no snapshot"))?;
        let fields = self.dtype.as_struct_fields().fields().collect::<Vec<_>>();
        let conditions = Conditions::compile(&self.dtype, filter, &[])?;
        let base = self.base.clone();
        let session = session.clone();
        // The list is filtered per scan. A manifest can inherit defaults from
        // its listing, so only its physical bytes are independent of the snapshot.
        let list = Cell::read(span(0, size)?, |b| Ok(Step::Ready(b.clone(), b.len())))
            .keyed::<Listing>(0, size, 0);
        Ok(Cell::read(list, move |bytes| {
            let mut selected = snapshot.clone();
            let mut ctx = ExecutionCtx::new(session.clone());
            let manifests = selected.matching_manifests(&bytes, |m| {
                !excluded(&snapshot, m, &fields, &conditions, &mut ctx).unwrap_or(false)
            })?;
            let paths = manifests
                .iter()
                .map(|m| resolve(&base, &m.manifest_path))
                .collect::<VortexResult<_>>()?;
            let requests = manifests
                .iter()
                .enumerate()
                .map(|(i, m)| {
                    let range = span(i, m.manifest_length as u64)?;
                    Ok(Cell::read(range, |b| Ok(Step::Ready(b.clone(), b.len())))
                        .keyed_range::<Manifest>(range, 0))
                })
                .collect::<VortexResult<Vec<_>>>()?;
            let session = session.clone();
            let base = base.clone();
            let formats = formats.clone();
            let directory = Cell::read(requests, move |inputs| {
                let decoded = manifests
                    .iter()
                    .zip(inputs)
                    .map(|(m, b)| m.decode(&b))
                    .collect::<VortexResult<_>>()?;
                let numbers = RefCell::new(BTreeMap::new());
                let plan = crate::plan_at(
                    selected.clone(),
                    decoded,
                    |name| {
                        let mut map = numbers.borrow_mut();
                        let next = u32::try_from(map.len())?;
                        Ok(*map.entry(name.to_owned()).or_insert(next))
                    },
                    |path| resolve(&base, path),
                    &session,
                    link,
                    &formats,
                )?;
                Ok(Step::Ready(plan, 0))
            });
            Ok(Step::Ready(Listing { paths, directory }, 0))
        }))
    }
}

fn excluded(
    snapshot: &SelectedSnapshot,
    manifest: &Manifest,
    fields: &[DType],
    conditions: &Conditions,
    ctx: &mut ExecutionCtx,
) -> VortexResult<bool> {
    let Some(summaries) = &manifest.partitions else {
        return Ok(false);
    };
    let Some(ids) = snapshot.sources(manifest.partition_spec_id) else {
        return Ok(false);
    };
    if ids.len() != summaries.len() || conditions.is_empty() {
        return Ok(false);
    }
    for c in conditions.iter() {
        if c.can_fail() {
            break;
        }
        let mut zones = Vec::new();
        for path in c.fields() {
            let [field] = &path[..] else { continue };
            let id = snapshot.schema.fields[field.0].id;
            let Some(kind) = snapshot.schema.fields[field.0].field_type.as_str() else {
                continue;
            };
            for ((source, transform), summary) in ids.iter().zip(summaries) {
                if *source != Some(id) || *transform == "void" {
                    continue;
                }
                let zone = Zone {
                    null_count: (!summary.contains_null).then_some(0),
                    nan_count: (summary.contains_nan == Some(false)).then_some(0),
                    ..Zone::default()
                };
                zones.push((
                    path,
                    crate::transforms::summary(
                        kind,
                        &fields[field.0],
                        transform,
                        summary.lower_bound.as_ref().map(|v| v.as_slice()),
                        summary.upper_bound.as_ref().map(|v| v.as_slice()),
                        zone,
                        ctx,
                    )?,
                ));
            }
        }
        let refs = zones.iter().map(|(path, z)| (*path, z)).collect::<Vec<_>>();
        if !c.prove(0..1, &refs, ctx)?.permits(0, true) {
            return Ok(true);
        }
    }
    Ok(false)
}
