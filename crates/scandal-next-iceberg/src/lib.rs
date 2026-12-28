//! A pinned Iceberg snapshot as a directory of unopened files.
mod deletes;
mod file;
pub mod open;
mod transforms;

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::sync::Arc;

use metadata::{DecodedManifest, ResolvedSnapshot, SelectedSnapshot};
use scandal::plan::FieldOrdinal;
pub use scandal_iceberg::metadata;
use scandal_next::condition::{InclusiveUpper, Zone, ZoneTable};
use scandal_next::format::Formats;
use scandal_next::plan::{Cell, Directory, Evidence, Object, Plan, Span};
use vortex_array::ExecutionCtx;
use vortex_error::{VortexResult, vortex_ensure};
use vortex_session::VortexSession;

/// The host resolves paths to stable object numbers without opening the objects.
pub fn plan(
    selected: SelectedSnapshot,
    manifests: Vec<DecodedManifest>,
    object: impl Fn(&str) -> VortexResult<u32>,
    session: &VortexSession,
) -> VortexResult<Arc<Plan>> {
    plan_with_formats(
        selected,
        manifests,
        object,
        session,
        &Formats::new([scandal_next_parquet::FORMAT])?,
    )
}

pub fn plan_with_formats(
    selected: SelectedSnapshot,
    manifests: Vec<DecodedManifest>,
    object: impl Fn(&str) -> VortexResult<u32>,
    session: &VortexSession,
    formats: &Formats,
) -> VortexResult<Arc<Plan>> {
    plan_at(
        selected,
        manifests,
        object,
        |p| Ok(p.to_owned()),
        session,
        Default::default(),
        formats,
    )
}

fn plan_at(
    selected: SelectedSnapshot,
    manifests: Vec<DecodedManifest>,
    object: impl Fn(&str) -> VortexResult<u32>,
    resolve: impl Fn(&str) -> VortexResult<String>,
    session: &VortexSession,
    link: scandal_next::scan::LinkEstimate,
    formats: &Formats,
) -> VortexResult<Arc<Plan>> {
    let (snapshot, positions) = ResolvedSnapshot::resolve_with_positions(selected, manifests)?;
    // The files of the snapshot, by the numbers their spans use: a device reads them by name. A
    // file of an Iceberg table is written once, so its path is its revision too.
    let listed = RefCell::new(BTreeMap::new());
    let object = |path: &str| -> VortexResult<u32> {
        let number = object(path)?;
        let named = Object {
            name: resolve(path)?.into_bytes(),
            revision: b"iceberg-immutable".to_vec(),
        };
        let same = *listed
            .borrow_mut()
            .entry(number)
            .or_insert_with(|| named.clone())
            == named;
        vortex_ensure!(same, "object {number} is two files");
        Ok(number)
    };
    let schema = &snapshot.snapshot.schema;
    let table = schema.evolution(session)?;
    let partitions = schema.identity_partition_lowerer(&table);
    let count = snapshot.files.len();
    vortex_ensure!(count <= Directory::MAX_FILES, "too many Iceberg files");
    let mut available = vec![false; table.fields().len()];
    let mut files = Vec::with_capacity(count);
    let mut shared = vec![];
    let mut inputs = vec![vec![]; count];
    for delete in positions {
        if delete.targets.is_empty() {
            continue;
        }
        let cell = deletes::positions(
            object(&delete.path)?,
            delete.file_size,
            delete.row_count,
            session,
        )?;
        for &index in &delete.targets {
            inputs[index].push(cell.clone());
        }
        shared.push(cell.index);
    }
    // Vectors are unique and validated by the resolver. Position files
    // can overlap and one file can target many paths. A sparse format
    // hides rows that the manifest counts.
    let records =
        Directory::records(snapshot.files.iter().zip(&inputs).map(|(data, positions)| {
            let rows = data.row_count;
            let dense = formats.named(&data.file_format).is_ok_and(|f| f.dense);
            let live = (dense && positions.is_empty())
                .then(|| rows - data.dv.as_ref().map_or(0, |dv| dv.row_count));
            (rows, live)
        }))?;
    for (data, positions) in snapshot.files.iter().zip(inputs) {
        let format = formats
            .named(&data.file_format)
            .map_err(|e| e.with_context(format!("Iceberg data file {}", data.path)))?;
        let mut evolution = table.clone();
        partitions.apply(data, &mut evolution)?;
        for (has, field) in available.iter_mut().zip(&schema.fields) {
            let id = field.id;
            *has |= evolution.missing_default(id).is_some()
                || data.lower_bounds.contains_key(&id)
                || data.upper_bounds.contains_key(&id)
                || data.null_counts.contains_key(&id)
                || data.nan_counts.contains_key(&id);
        }
        let deletes = deletes::for_file(data, format.dense, positions, &object, session)?;
        files.push((
            object(&data.path)?,
            data.file_size,
            data.row_count,
            format,
            evolution,
            deletes,
        ));
    }
    // Each footer must agree with its manifest before it can supply rows.
    let files = Arc::new(files);
    let mut transformed = std::collections::BTreeSet::new();
    for data in &snapshot.files {
        for (id, t, _) in data.transforms.iter() {
            transformed.insert((*id, t.clone()));
        }
    }
    let metrics = Cell::ready((
        snapshot.files,
        snapshot.snapshot.schema,
        table.clone(),
        Arc::clone(&files),
    ));
    let mapping = snapshot.snapshot.file_mapping;
    let footer_session = session.clone();
    let plan_session = session.clone();
    let table_dtype = table.table_dtype().clone();
    let mut directory = Directory::lazy(table_dtype.clone(), count, move |i| {
        let (object, size, rows, format, evolution, deletes) = files[i].clone();
        let mapping = Arc::clone(&mapping);
        let bind_session = plan_session.clone();
        let tail = Span::first(object, size, count, link);
        let footer = Cell::read(format.open(tail, &footer_session), move |file| {
            vortex_ensure!(
                file.rows() == rows,
                "manifest and footer disagree on row count"
            );
            let plan = file::bind(&file, &evolution, &mapping, &bind_session)?;
            Ok(scandal_next::plan::Step::Ready(plan, 0))
        });
        let schema = table_dtype.clone();
        Cell::read(Vec::<Span>::new(), move |_| {
            let unopened = Plan::unopened(rows, schema.clone(), footer.clone());
            let plan = Plan::deletes_over_exact(Arc::new(unopened), Arc::clone(&deletes))?;
            Ok(scandal_next::plan::Step::Ready(Arc::new(plan), 0))
        })
    });
    directory = directory.with_evidence(records);
    for cell in shared {
        directory = directory.holding(&cell);
    }
    let mut directory = directory.with_objects(listed.into_inner())?;
    for (id, transform) in transformed {
        let Some(i) = table.fields().iter().position(|f| f.field_id == Some(id)) else {
            continue;
        };
        let session = session.clone();
        let zones = Cell::zones(metrics.clone(), move |(data, schema, table, _)| {
            let kind = schema.fields[i].field_type.as_str().unwrap_or_default();
            let values = data.iter().map(|d| {
                let (_, t, name) = d
                    .transforms
                    .iter()
                    .find(|(source, t, _)| *source == id && *t == transform)?;
                Some((t.as_str(), d.partition.get(name)?))
            });
            transforms::files(
                kind,
                &table.fields()[i].dtype,
                Directory::row_ends(count),
                values,
                &mut ExecutionCtx::new(session.clone()),
            )
        });
        directory = directory.with_evidence(Evidence::Zones(Arc::new(move |path| {
            (path == [FieldOrdinal(i)]).then(|| zones.clone())
        })));
    }
    if available.contains(&true) {
        let ends = Directory::row_ends(count);
        let zones = available
            .into_iter()
            .enumerate()
            .map(|(i, has)| {
                if !has {
                    return None;
                }
                let (ends, session) = (Arc::clone(&ends), session.clone());
                Some(Cell::zones(
                    metrics.clone(),
                    move |(data, schema, table, files)| {
                        let id = schema.fields[i].id;
                        let zones = data
                            .iter()
                            .zip(files.iter())
                            .map(|(data, (_, _, _, _, evolution, _))| {
                                // Counts used for proofs refer to directory addresses, including holes.
                                if let Some(value) = evolution.missing_default(id) {
                                    Zone {
                                        min: Some(value.clone()),
                                        upper: Some(InclusiveUpper(value.clone())),
                                        null_count: Some(if value.is_null() {
                                            Directory::STRIDE
                                        } else {
                                            0
                                        }),
                                        ..Zone::default()
                                    }
                                } else if let Some(s) =
                                    data.column_bound(table, Some(schema), FieldOrdinal(i))
                                {
                                    Zone {
                                        min: s.min,
                                        upper: s.max.map(InclusiveUpper),
                                        null_count: s.null_count.map(|n| {
                                            if n == data.row_count {
                                                Directory::STRIDE
                                            } else {
                                                n
                                            }
                                        }),
                                        nan_count: s.nan_count,
                                        ..Zone::default()
                                    }
                                } else {
                                    Zone::default()
                                }
                            })
                            .collect::<Vec<_>>();
                        ZoneTable::from_zones(
                            table.fields()[i].dtype.clone(),
                            Arc::clone(&ends),
                            &zones,
                            &mut ExecutionCtx::new(session.clone()),
                        )
                    },
                ))
            })
            .collect::<Vec<_>>();
        directory = directory.with_evidence(Evidence::Zones(Arc::new(move |path| {
            let [field] = path else { return None };
            zones.get(field.0)?.clone()
        })));
    }
    Ok(Arc::new(directory))
}
