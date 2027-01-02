//! The three layers above a data directory. Only metadata is needed for binding.
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::sync::Arc;

use scandal::condition::{Conditions, Zone};
use scandal::format::Formats;
use scandal::location::TableLocation;
use scandal::plan::{Cell, Plan, Span, Step};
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
        let Some(stem) = name
            .strip_suffix(".gz.metadata.json")
            .or_else(|| name.strip_suffix(".metadata.json.gz"))
            .or_else(|| name.strip_suffix(".metadata.json"))
            .filter(|stem| !stem.ends_with(".gz"))
        else {
            continue;
        };
        let number = stem.split_once('-').map_or(stem, |(number, _)| number);
        let digits = number.strip_prefix('v').unwrap_or(number);
        if let Ok(v) = digits.parse::<u64>() {
            let hadoop = stem == number
                && stem.starts_with('v')
                && digits.bytes().all(|b| b.is_ascii_digit());
            versions
                .entry(v)
                .and_modify(|x| *x = None)
                .or_insert(Some((path, hadoop)));
        }
    }
    let ambiguous = || vortex_err!("no unique latest Iceberg metadata file");
    let Some(mut version) = hint else {
        let (_, entry) = versions.pop_last().ok_or_else(ambiguous)?;
        return Ok(entry.ok_or_else(ambiguous)?.0);
    };

    // Hadoop publishes consecutive versions by rename. A UUID file can be
    // an uncommitted catalog write, so it cannot extend that sequence.
    let (mut path, hadoop) = versions.remove(&version).flatten().ok_or_else(ambiguous)?;
    if hadoop {
        while let Some(next) = version.checked_add(1) {
            let Some(entry) = versions.remove(&next) else {
                break;
            };
            let (candidate, hadoop) = entry.ok_or_else(ambiguous)?;
            if !hadoop {
                break;
            }
            path = candidate;
            version = next;
        }
    }
    Ok(path)
}

pub fn hint(size: u64) -> VortexResult<Cell<u64>> {
    Ok(Cell::keyed_range(span(0, size)?, (), |bytes, _| {
        let value = std::str::from_utf8(bytes)
            .ok()
            .and_then(|s| s.trim().trim_start_matches('v').parse().ok())
            .ok_or_else(|| vortex_err!("invalid Iceberg version-hint.text"))?;
        Ok(Step::Ready(value, 0))
    }))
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
    let json = Cell::keyed_range(span(0, size)?, (), |bytes, _| {
        Ok(Step::Ready(TableMetadata::parse(bytes)?, bytes.len()))
    });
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
            .map(|s| TableLocation::resolve(&base, &s.manifest_list))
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
        link: scandal::scan::LinkEstimate,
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
        let list = Cell::bytes(span(0, size)?);
        Ok(Cell::read(list, move |bytes| {
            let mut selected = snapshot.clone();
            let mut ctx = ExecutionCtx::new(session.clone());
            let manifests = selected.matching_manifests(&bytes, |m| {
                !excluded(&snapshot, m, &fields, &conditions, &mut ctx).unwrap_or(false)
            })?;
            let paths = manifests
                .iter()
                .map(|m| TableLocation::resolve(&base, &m.manifest_path))
                .collect::<VortexResult<_>>()?;
            let requests = manifests
                .iter()
                .enumerate()
                .map(|(i, m)| {
                    let range = span(i, m.manifest_length as u64)?;
                    Ok(Cell::bytes(range))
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
                    |path| TableLocation::resolve(&base, path),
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
