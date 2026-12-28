//! Position files have their own row domain. Intersect the two page grids
//! there, then return positions in the data file's coordinates.
use std::ops::Range;
use std::sync::Arc;

use roaring::RoaringTreemap;
use scandal::kernel::RowSet;
use scandal::plan::FieldOrdinal;
use scandal_iceberg::PuffinDv;
use scandal_iceberg::metadata::DataFile;
use scandal_next::condition::{InclusiveUpper, Zone, ZoneTable};
use scandal_next::plan::{Cell, ColumnPlan, Evidence, Need, Plan, Shape, Span, Step};
use vortex_array::arrays::{PrimitiveArray, VarBinViewArray};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::{ExecutionCtx, VortexSessionExecute};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

#[derive(Clone)]
pub struct Positions {
    file: Cell<Arc<Plan>>,
    pub index: Cell<Vec<Arc<Column>>>,
}

pub struct Column(Vec<Page>);

struct Page {
    rows: Range<u64>,
    zone: Zone,
    values: Cell<Values>,
}

enum Values {
    Paths(Vec<(Range<u64>, String)>),
    Positions { array: Vec<i64>, sorted: bool },
}

fn column(
    group: &Plan,
    field: usize,
    start: u64,
    names: bool,
    session: &VortexSession,
) -> VortexResult<Cell<Column>> {
    let plan = group.field(field)?;
    let zones = plan
        .evidence()
        .iter()
        .find_map(|e| match e {
            Evidence::Zones(get) => get(&[]),
            _ => None,
        })
        .or_else(|| {
            group.evidence().iter().find_map(|e| match e {
                Evidence::Zones(get) => get(&[FieldOrdinal(field)]),
                _ => None,
            })
        });
    let refined = plan
        .refinement()
        .cloned()
        .unwrap_or_else(|| Cell::ready(plan));
    let session = session.clone();
    Ok(Cell::read(
        (refined, zones),
        move |(plan, zones): (_, Option<Arc<ZoneTable>>)| {
            let mut ctx = ExecutionCtx::new(session.clone());
            let ends = match plan.shape() {
                Shape::Concat { row_ends, .. } => Arc::clone(row_ends),
                _ => Arc::from([plan.rows()]),
            };
            let zones = zones.filter(|z| {
                z.row_ends() == &ends || (z.row_ends().len() == 1 && z.covers(plan.rows()))
            });
            let mut pages = Vec::with_capacity(ends.len());
            let mut base = start;
            for (i, &end) in ends.iter().enumerate() {
                let page = match plan.shape() {
                    Shape::Concat { .. } => plan.get(i)?,
                    _ => Arc::clone(plan.as_ref()),
                };
                let zone = match &zones {
                    Some(z) => z.claim(if z.row_ends().len() == 1 { 0 } else { i }, &mut ctx)?,
                    None => Zone::default(),
                };
                let rows = base..start + end;
                // Equal inclusive bounds with no nulls determine every path.
                let values = if names
                    && zone.null_count == Some(0)
                    && let (Some(lo), Some(hi)) = (&zone.min, &zone.upper)
                    && lo == &hi.0
                    && let Some(name) = lo.as_utf8().value()
                {
                    Cell::ready(Values::Paths(vec![(rows.clone(), name.to_string())]))
                } else {
                    values(&page, base, names, session.clone())?
                };
                pages.push(Page { rows, zone, values });
                base = start + end;
            }
            Ok(Step::Ready(Column(pages), ends.len() * size_of::<Page>()))
        },
    ))
}

fn values(
    page: &ColumnPlan,
    base: u64,
    names: bool,
    session: VortexSession,
) -> VortexResult<Cell<Values>> {
    // The page's data (or codes) locate its physical values in this
    // immutable file. The dictionary is fixed by the same footer.
    fn data(plan: &ColumnPlan) -> Option<Span> {
        let direct = |inputs: &[Need]| {
            inputs.iter().find_map(|n| match n {
                Need::Bytes(span) => Some(*span),
                Need::Value(_) => None,
            })
        };
        match plan.shape() {
            Shape::Leaf(leaf) => direct(leaf.inputs()),
            Shape::Packed(cell) => direct(cell.erase().inputs()),
            Shape::Dict { codes, .. } => data(codes),
            _ => None,
        }
    }
    let cell = Cell::read(page.array_value()?, move |array| {
        let mut ctx = ExecutionCtx::new(session.clone());
        vortex_ensure!(array.all_valid(&mut ctx)?, "null position delete");
        if !names {
            let array = array.as_ref().clone().execute::<PrimitiveArray>(&mut ctx)?;
            let array = array.as_slice::<i64>().to_vec();
            let sorted = array.is_sorted();
            let weight = size_of_val(&array[..]);
            return Ok(Step::Ready(Values::Positions { array, sorted }, weight));
        }
        // Keep one name per run. A shared page can serve thousands of files.
        let paths = array
            .as_ref()
            .clone()
            .execute::<VarBinViewArray>(&mut ctx)?;
        let mut runs = vec![];
        let mut i = 0;
        let mut weight = 0;
        while i < array.len() {
            let path = paths.bytes_at(i);
            let mut j = i + 1;
            while j < array.len() && paths.bytes_at(j) == path {
                j += 1;
            }
            weight += size_of::<(Range<u64>, String)>() + path.len();
            let name = std::str::from_utf8(path.as_slice())
                .map_err(|e| vortex_err!("invalid file path: {e}"))?;
            runs.push((base + i as u64..base + j as u64, name.to_owned()));
            i = j;
        }
        // Stable so repeated runs of one path retain delete-file order.
        runs.sort_by(|a, b| a.1.cmp(&b.1));
        Ok(Step::Ready(Values::Paths(runs), weight))
    });
    Ok(match data(page) {
        Some(span) => cell.keyed_range::<Values>(span, usize::from(names)),
        None => cell,
    })
}

pub fn positions(object: u32, size: u64, count: u64, session: &VortexSession) -> Positions {
    let file = scandal_next_parquet::open(object, size, session);
    let session = session.clone();
    let columns = Cell::read(file.clone(), move |plan| {
        vortex_ensure!(plan.rows() == count, "position delete count mismatch");
        let fields = plan.dtype().as_struct_fields();
        let field = |name: &str| {
            fields
                .names()
                .iter()
                .position(|n| n.as_ref() == name)
                .ok_or_else(|| vortex_err!("missing {name}"))
        };
        let path = field("file_path")?;
        let pos = field("pos")?;
        vortex_ensure!(
            matches!(fields.field_by_index(path), Some(DType::Utf8(_)))
                && matches!(
                    fields.field_by_index(pos),
                    Some(DType::Primitive(PType::I64, _))
                ),
            "invalid position columns"
        );
        let Shape::Concat { row_ends, .. } = plan.shape() else {
            return Err(vortex_err!("expected position groups"));
        };
        let mut columns = Vec::new();
        let mut start = 0;
        for (i, &end) in row_ends.iter().enumerate() {
            let group = plan.get(i)?;
            columns.push(column(&group, path, start, true, &session)?);
            columns.push(column(&group, pos, start, false, &session)?);
            start = end;
        }
        let weight = columns.len() * size_of::<Cell<Column>>();
        Ok(Step::Ready(columns, weight))
    });
    let index = Cell::indexed(columns, file.clone(), |columns, parts| {
        if parts.len() == 0 && !columns.is_empty() {
            return Ok(Step::More(columns.as_ref().clone()));
        }
        Ok(Step::Ready(
            parts.collect(),
            columns.len() * size_of::<Arc<Column>>(),
        ))
    });
    Positions { file, index }
}

impl Page {
    fn may_name(&self, path: &str) -> bool {
        self.zone
            .min
            .as_ref()
            .and_then(|s| s.as_utf8().value())
            .is_none_or(|s| s.as_str() <= path)
            && self
                .zone
                .upper
                .as_ref()
                .and_then(|s| s.0.as_utf8().value())
                .is_none_or(|s| s.as_str() >= path)
    }

    fn may_hit(&self, live: &RowSet, rows: u64) -> bool {
        let min = self
            .zone
            .min
            .as_ref()
            .and_then(|s| s.as_primitive().typed_value::<i64>());
        let max = self
            .zone
            .upper
            .as_ref()
            .and_then(|s| s.0.as_primitive().typed_value::<i64>());
        match (min, max) {
            (Some(a), Some(b)) if a >= 0 && a <= b && (b as u64) < rows => {
                live.overlaps_range(a as u64..b as u64 + 1)
            }
            _ => true,
        }
    }
}

// The columns need not start their pages at the same delete row. Walk
// both grids in order, requesting each surviving page once.
fn candidates<'a>(index: &'a [Arc<Column>], path: &str, live: &RowSet, rows: u64) -> Vec<&'a Page> {
    let mut wanted = vec![];
    for pair in index.as_chunks::<2>().0 {
        let (paths, positions) = (&pair[0].0, &pair[1].0);
        let mut first = 0;
        let mut last = None;
        for names in paths
            .iter()
            .filter(|p| !p.rows.is_empty() && p.may_name(path))
        {
            while first < positions.len() && positions[first].rows.end <= names.rows.start {
                first += 1;
            }
            let mut take_names = true;
            for page in positions[first..]
                .iter()
                .take_while(|p| p.rows.start < names.rows.end)
            {
                if page.rows.is_empty() || !page.may_hit(live, rows) {
                    continue;
                }
                if take_names {
                    wanted.push(names);
                    take_names = false;
                }
                if last != Some(page.rows.start) {
                    wanted.push(page);
                    last = Some(page.rows.start);
                }
            }
        }
    }
    wanted
}

impl Positions {
    fn selected(&self, path: Arc<str>, rows: u64, live: RowSet) -> Cell<RowSet> {
        Cell::indexed(
            self.index.clone(),
            self.file.clone(),
            move |index, values| {
                let wanted = candidates(&index, &path, &live, rows);
                if values.len() == 0 && !wanted.is_empty() {
                    return Ok(Step::More(
                        wanted.iter().map(|p| p.values.clone()).collect(),
                    ));
                }
                // Match actual path runs to the independently paged positions.
                let mut runs = vec![];
                let mut positions = vec![];
                for (page, value) in wanted.into_iter().zip(values) {
                    match value.as_ref() {
                        Values::Paths(paths) => {
                            let first = paths.partition_point(|(_, p)| p.as_str() < path.as_ref());
                            runs.extend(
                                paths[first..]
                                    .iter()
                                    .take_while(|(_, p)| p == path.as_ref())
                                    .map(|(r, _)| r.clone()),
                            );
                        }
                        Values::Positions { .. } => positions.push((page.rows.clone(), value)),
                    }
                }
                let mut gone = RoaringTreemap::new();
                let mut first = 0;
                for (page, value) in positions {
                    let Values::Positions { array, sorted } = value.as_ref() else {
                        unreachable!()
                    };
                    while first < runs.len() && runs[first].end <= page.start {
                        first += 1;
                    }
                    for range in runs[first..].iter().take_while(|r| r.start < page.end) {
                        let start = usize::try_from(range.start.max(page.start) - page.start)?;
                        let end = usize::try_from(range.end.min(page.end) - page.start)?;
                        let mut slice = &array[start..end];
                        if *sorted && let Some(bounds) = live.bounds() {
                            vortex_ensure!(
                                slice[0] >= 0 && (slice[slice.len() - 1] as u64) < rows,
                                "delete outside {path}"
                            );
                            let lo = slice.partition_point(|&i| (i as u64) < bounds.start);
                            let hi = slice.partition_point(|&i| (i as u64) < bounds.end);
                            slice = &slice[lo..hi];
                        }
                        if *sorted && rows > 0 && live.len() == rows {
                            gone.extend(slice.iter().map(|&i| i as u64));
                        } else {
                            for &i in slice {
                                vortex_ensure!(
                                    i >= 0 && (i as u64) < rows,
                                    "delete outside {path}"
                                );
                                if live.contains(i as u64) {
                                    gone.insert(i as u64);
                                }
                            }
                        }
                    }
                }
                let weight = gone.serialized_size();
                Ok(Step::Ready(RowSet::from_roaring(gone)?, weight))
            },
        )
    }
}

pub fn for_file(
    data: &DataFile,
    positions: Vec<Positions>,
    object: &impl Fn(&str) -> VortexResult<u32>,
    session: &VortexSession,
) -> VortexResult<Arc<ColumnPlan>> {
    let rows = data.row_count;
    if let Some(dv) = &data.dv {
        let span = Span {
            object: object(&dv.path)?,
            offset: dv.offset,
            len: u32::try_from(dv.length)?,
        };
        let deleted = dv.row_count;
        vortex_ensure!(deleted <= rows, "invalid Iceberg deletion count");
        let parsed = Cell::read(span, move |bytes| {
            Ok(Step::Ready(PuffinDv::parse(bytes)?, span.len as usize))
        })
        .keyed_range::<PuffinDv>(span, 0);
        let set = Cell::read(parsed, move |set| {
            vortex_ensure!(
                set.len() == deleted && set.bounds().is_none_or(|r| r.end <= rows),
                "invalid Iceberg deletion vector"
            );
            Ok(Step::Ready(set.as_ref().clone(), 0))
        });
        let mut flags = ColumnPlan::flags(rows, set);
        if rows > 0 {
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
        return Ok(Arc::new(flags));
    }
    if positions.is_empty() {
        let mut flags = ColumnPlan::flags(rows, Cell::ready(RowSet::empty()));
        if rows > 0 {
            let zone = Zone {
                min: Some(false.into()),
                upper: Some(InclusiveUpper(false.into())),
                min_exact: true,
                max_exact: true,
                null_count: Some(0),
                sum: Some(0u64.into()),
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
        return Ok(Arc::new(flags));
    }
    let path: Arc<str> = data.path.clone().into();
    let flags = ColumnPlan::selected_flags(rows, move |live| {
        let mut sets = positions
            .iter()
            .map(|p| p.selected(Arc::clone(&path), rows, live.clone()))
            .collect::<Vec<_>>();
        if sets.len() == 1 {
            return sets.remove(0);
        }
        Cell::read(sets, |sets| {
            let set = RowSet::union_all(sets.map(|s| s.as_ref().clone()));
            let weight = usize::try_from(set.len())? * size_of::<u64>();
            Ok(Step::Ready(set, weight))
        })
    });
    Ok(Arc::new(flags))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_pages_cannot_hide_the_next_position() {
        let page = |rows| Page {
            rows,
            zone: Zone::default(),
            values: Cell::ready(Values::Paths(vec![])),
        };
        let index = [
            Arc::new(Column(vec![page(0..3)])),
            Arc::new(Column(vec![page(0..1), page(1..1), page(1..3)])),
        ];
        let rows: Vec<_> = candidates(&index, "a", &RowSet::from_range(0..3), 3)
            .iter()
            .map(|p| p.rows.clone())
            .collect();
        assert_eq!(rows, [0..3, 0..1, 1..3]);
    }

    #[test]
    fn zero_rows_cannot_have_a_deleted_position() -> VortexResult<()> {
        let page = |values| {
            Arc::new(Column(vec![Page {
                rows: 0..1,
                zone: Zone::default(),
                values: Cell::ready(values),
            }]))
        };
        let source = Positions {
            file: Cell::ready(Arc::new(Plan::concat(
                DType::Struct(Default::default(), Nullability::NonNullable),
                vec![],
            )?)),
            index: Cell::ready(vec![
                page(Values::Paths(vec![(0..1, "a".into())])),
                page(Values::Positions {
                    array: vec![0],
                    sorted: true,
                }),
            ]),
        };
        let cell = source.selected("a".into(), 0, RowSet::empty());
        let answer = scandal_next::seam::load(
            &cell,
            &scandal::session::new_scan_session(),
            |_| unreachable!(),
        );
        assert!(answer.is_err_and(|e| e.to_string().contains("delete outside")));
        Ok(())
    }
}
