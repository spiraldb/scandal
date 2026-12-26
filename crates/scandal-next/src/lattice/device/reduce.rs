//! Handoff, grouped pieces and retirement of the last page user.
use super::*;

impl File {
    pub(super) fn pieces(&self,d:&Device,n:u64) -> u64 {
        match d.lattice.query.aggregate() {
            Some(Output::Aggregate { keys,.. }) if !keys.is_empty() => (n/crate::policy::SPLIT_ROWS).max(1),
            _ => 1,
        }
    }
    pub(super) fn reduce(&self,d:&Device,seat:&mut Seat,now:&dyn Fn()->u64,index:usize,i:usize) -> VortexResult<()> {
        let (lattice,cols,begin) = (&d.lattice,&self.cols,now());
        let emit = |start,rows,array| {
            let sequence = d.sequence.fetch_add(1,Relaxed);
            let credit = self.at(index).grant.lock().as_ref().map(|g|g.0.clone());
            d.output.push((Batch {start,rows,array,sequence},credit))
        };
        let live = self.at(index).state.lock().0.clone();
        if !live.is_empty() {
            let (input,out) = lattice.query.projection.as_ref().unwrap();
            let count = self.pieces(d,live.len());
            let rows = if count==1 { live } else {
                let n = live.len().div_ceil(count);
                let start = i as u64*n;
                live.delivery_prefix(start+n,false).difference(&live.delivery_prefix(start,false))
            };
            let span = rows.bounds().unwrap();
            let batch = input.build(rows.len() as usize,|col|selected(&cols[col],&span,&rows))?;
            let mut ctx = lattice.ctx.clone();
            match out {
                Output::Aggregate { keys,requests,.. } if keys.is_empty() => {
                    if seat.0.is_none() { seat.0 = Some(AccumulatorSet::try_new(requests)?) }
                    seat.0.as_mut().unwrap().accumulate_batch(&batch,&mut ctx)?;
                }
                Output::Aggregate { keys,requests,.. } => {
                    let started = now();
                    let array = eval_grouped_partials(&batch,keys,requests,&mut seat.1,&mut ctx)?;
                    d.records.group(array.len(),now().saturating_sub(started));
                    emit(self.base+span.start,RowSet::empty(),array);
                }
                Output::Project(expr) => {
                    let array = execute_projected_array(apply_bound_rebound(batch,expr)?,&mut ctx)?;
                    let rows = rows.shifted_forward(self.base)?;
                    for start in (0..array.len()).step_by(lattice.batch as usize) {
                        let end = start.saturating_add(lattice.batch as usize).min(array.len());
                        let slice = if end-start==array.len() { array.clone() } else { array.slice(start..end)? };
                        let positions = rows.delivery_prefix(end as u64,false).difference(&rows.delivery_prefix(start as u64,false));
                        let at = positions.bounds().unwrap().start;
                        emit(at,positions,slice);
                    }
                    if array.len() as u64>lattice.batch { (d.notify)() }
                }
                _ => unimplemented!("unnest"),
            }
        }
        lattice.publish_samples(&mut seat.2);
        d.records.handoff(now().saturating_sub(begin));
        Ok(())
    }
    // Only the last prefix of this reduction can release its inputs.
    pub(in super::super) fn retire(&self,d:&Device,push:&SendWork<'_>,i:usize) {
        let Strip {decision:strip,state,..} = self.at(i);
        let cols = &self.cols;
        for (col,column) in cols.iter().enumerate() {
            for j in covering(column,&strip.rows) {
                if self.retained[col][j].0.fetch_sub(1,AcqRel)==1 {
                    self.retained[col][j].1.lock().take();
                    if let Some(value) = column.2[j].value.get() { value.lock().take(); }
                    self.inputs[col][j].lock().take();
                }
            }
        }
        let (_,ahead) = self.at(i).grant.lock().take().unwrap();
        d.scan.delivered(strip);
        self.at(i).mark.store(u64::MAX,Release);
        if d.speculative {
            // A newer test removed the last candidate, or a
            // later hint erased an already settled handoff.
            let lost = ahead.is_some_and(|cut|cut ||
                !strip.decided().unwrap().is_empty() && state.lock().0.is_empty());
            let _ = d.width.try_update(AcqRel,Acquire,|w|Some(if lost { (w/2).max(d.workers) } else { w.saturating_mul(2) }));
        }
        if d.ordered && (i+1<self.through.load(Acquire) || i+1==self.strips.len() && self.g+1<d.groups.len()) {
            self.signal(d,push,i+1,Goal::Groups)
        }
        if self.remaining.fetch_sub(1,AcqRel)==1 { d.active[self.g].store(None) }
    }
}
