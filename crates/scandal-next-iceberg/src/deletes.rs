//! A whole position file may name several data files. A Puffin range names just one.
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{Array, Int64Array, StringArray};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use scandal::kernel::RowSet;
use scandal_iceberg::PuffinDv;
use scandal_iceberg::metadata::DataFile;
use scandal_next::condition::{InclusiveUpper, Zone, ZoneTable};
use scandal_next::plan::{Cell, ColumnPlan, Evidence, Span, Step};
use vortex_array::VortexSessionExecute;
use vortex_array::dtype::{DType, Nullability};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

type Positions = BTreeMap<String, RowSet>;

pub fn positions(span: Span, count: u64) -> Cell<Positions> {
    Cell::read(span, move |bytes| {
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes.clone().into_bytes())
            .map_err(|e| vortex_err!("position footer: {e}"))?;
        let index = |name| {
            reader
                .schema()
                .index_of(name)
                .map_err(|e| vortex_err!("{e}"))
        };
        let mask = ProjectionMask::roots(
            reader.parquet_schema(),
            [index("file_path")?, index("pos")?],
        );
        let batches = reader
            .with_projection(mask)
            .build()
            .map_err(|e| vortex_err!("{e}"))?;
        let mut paths = BTreeMap::<String, Vec<u64>>::new();
        let mut seen = 0;
        for batch in batches {
            let batch = batch.map_err(|e| vortex_err!("{e}"))?;
            let names = batch
                .column_by_name("file_path")
                .and_then(|a| a.as_any().downcast_ref::<StringArray>())
                .ok_or_else(|| vortex_err!("expected string file_path"))?;
            let rows = batch
                .column_by_name("pos")
                .and_then(|a| a.as_any().downcast_ref::<Int64Array>())
                .ok_or_else(|| vortex_err!("expected long pos"))?;
            vortex_ensure!(
                names.null_count() == 0 && rows.null_count() == 0,
                "null position delete"
            );
            for i in 0..batch.num_rows() {
                let path = names.value(i);
                let pos = u64::try_from(rows.value(i))?;
                if let Some(positions) = paths.get_mut(path) {
                    positions.push(pos);
                } else {
                    paths.insert(path.to_owned(), vec![pos]);
                }
            }
            seen += batch.num_rows() as u64;
        }
        vortex_ensure!(count == seen, "position delete count mismatch");
        let weight = usize::try_from(seen)? * size_of::<u64>()
            + paths.keys().map(String::len).sum::<usize>();
        let parsed = paths
            .into_iter()
            .map(|(path, rows)| Ok((path, RowSet::from_indices(rows)?)))
            .collect::<VortexResult<Positions>>()?;
        Ok(Step::Ready(parsed, weight))
    })
}

pub fn for_file(
    data: &DataFile,
    positions: Vec<Cell<Positions>>,
    object: &impl Fn(&str) -> VortexResult<u32>,
    session: &VortexSession,
) -> VortexResult<Option<Arc<ColumnPlan>>> {
    let rows = data.row_count;
    if let Some(dv) = &data.dv {
        let span = Span {
            object: object(&dv.path)?,
            offset: dv.offset,
            len: u32::try_from(dv.length)?,
        };
        let deleted = dv.row_count;
        vortex_ensure!(deleted <= rows, "invalid Iceberg deletion count");
        let set = Cell::read(span, move |bytes| {
            let set = PuffinDv::parse_for_file(bytes, rows, Some(deleted))?;
            Ok(Step::Ready(set, span.len as usize))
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
        return Ok(Some(Arc::new(flags)));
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
        return Ok(Some(Arc::new(flags)));
    }
    let path = data.path.clone();
    let set = Cell::read(positions, move |inputs| {
        let mut set = RowSet::empty();
        for positions in inputs {
            if let Some(found) = positions.get(&path) {
                vortex_ensure!(
                    found.bounds().is_none_or(|r| r.end <= rows),
                    "delete outside {path}"
                );
                set = set.union(found);
            }
        }
        let weight = usize::try_from(set.len())? * size_of::<u64>();
        Ok(Step::Ready(set, weight))
    });
    Ok(Some(Arc::new(ColumnPlan::flags(rows, set))))
}
