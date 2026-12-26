//! Visit each file or row group only on its planning turn.
use super::*;

pub(super) fn arguments(spans: Vec<Span>, slots: &mut FxHashMap<Span, Input<Bytes>>) -> Args {
    spans.into_iter().map(|s| {
        let slot = slots.entry(s).or_insert_with(|| Arc::new(Slot::new(
            s.offset..s.offset + u64::from(s.len))));
        (s,slot.clone())
    }).collect()
}

type Tables = Vec<(usize, Arc<dyn AnyCell>)>;

impl Lattice {
    pub(super) fn groups_at_root(&self) -> Vec<u64> {
        match self.plan.shape() {
            Shape::Struct { .. } => vec![0],
            Shape::Concat { row_ends,.. } => (0..row_ends.len())
                .map(|i| if i == 0 { 0 } else { row_ends[i-1] }).collect(),
            _ => unimplemented!("flat groups without deletes"),
        }
    }

    pub(super) fn stretches(&self, cols:&[Column], rows:u64) -> Vec<Strip> {
        let known: Arc<[_]> = cols[..self.query.projected].iter().map(|c| c.2.clone()).collect();
        let mut ends: Vec<_> = cols.iter().flat_map(|c| c.2.iter().map(|p| p.rows.end)).collect();
        ends.push(rows);
        ends.sort_unstable();
        ends.dedup();
        let mut start = 0;
        ends.into_iter().filter(|end| *end > 0).map(|end| {
            let rows = start..end;
            start = end;
            (Decision::new(rows.clone(), known.clone(), 0),
             Mutex::new((RowSet::from_range(rows),vec![],0)), AtomicUsize::new(known.len()))
        }).collect()
    }

    pub(super) fn zone_inputs(&self, root:&Plan, cols:&[Column], spans:&mut Vec<Span>) -> Tables {
        let mut tables = vec![];
        for (i,col) in cols.iter().enumerate() {
            if !self.query.conditions.iter().any(|c| c.input.columns.contains(&i)) { continue }
            let path = &self.query.columns[i].path;
            for (_,cell) in root.zone_cells(path,false).chain(col.1.zone_cells(&[],false)) {
                pages::needs(cell.inputs(),spans);
                tables.push((i,cell));
            }
        }
        tables
    }

    pub(super) fn judge(&self, rows:u64, tables:&Tables, args:&Args) -> VortexResult<Tests> {
        let tables: Vec<_> = tables.iter().filter_map(|(col,cell)| {
            let table = self.table(&**cell,&|s|io::bytes(args,s))?;
            Some((&self.query.columns[*col].path,table))
        }).collect();
        let zones:Vec<_> = tables.iter().map(|(path,table)| (*path,&**table)).collect();
        let mut ctx = self.ctx.clone();
        self.query.conditions.iter().map(|c| {
            let proof = c.prove(0..rows,&zones,&mut ctx)?;
            Ok((c.id(),proof.accept,proof.reject))
        }).collect()
    }
}

/// A chunk can itself be chunked, including below the codes of a
/// dictionary. Hold the descriptions we visited for the later decode.
pub(super) fn page_inputs(plan: Arc<ColumnPlan>, spans: &mut Vec<Span>) -> VortexResult<Arc<ColumnPlan>> {
    match plan.shape() {
        Shape::Concat { row_ends,.. } => {
            let parts = (0..row_ends.len()).map(|i| page_inputs(plan.get(i)?,spans))
                .collect::<VortexResult<_>>()?;
            Ok(Arc::new(ColumnPlan::concat(plan.dtype().clone(),parts)?))
        }
        Shape::Dict { codes,values } => {
            let codes = page_inputs(codes.clone(),spans)?;
            pages::needs(values.entries().erase().inputs(),spans);
            Ok(Arc::new(ColumnPlan::dict(codes,values.clone())?))
        }
        _ => {
            pages::demands(&plan,spans);
            Ok(plan)
        }
    }
}
