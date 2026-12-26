//! Estimate the whole input plus decoded and packed views. Charge once
//! before the first column of an aligned group can run.
use super::*;

pub(super) type Grant = Box<dyn FnOnce() + Send + Sync>;

pub(super) fn reserve(bank:&Bank<Engine>, cols:&[Column],rows:&Range<u64>,required:bool) -> VortexResult<Option<Grant>> {
    let mut spans = vec![];
    let mut charge = 0;
    for col in cols {
        for i in covering(col,rows) {
        let data = pages::codes(&col.1);
        let plan = match data.shape() {
            Shape::Concat { .. } => data.get(i)?,
            _ => data.clone(),
        };
        pages::demands(&plan,&mut spans);
        charge += 2*plan.rows() as usize*plan.dtype().element_size().unwrap_or(16);
        }
    }
    charge += spans.iter().map(|s| s.len as usize).sum::<usize>();
    Ok(bank.fund_handoff(charge.max(1),required).map(|g| Box::new(g) as Grant))
}
