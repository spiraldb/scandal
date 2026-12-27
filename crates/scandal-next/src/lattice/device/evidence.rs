//! Until a slot is required, the coarse spans are a price, not a subscription.
use super::*;
use crate::plan::Cell;

pub(in crate::lattice::cursor::device) struct Inputs {
    pub(super) plan:Arc<ColumnPlan>,
    pub(super) base:u64,
    pub(in crate::lattice::cursor::device) args:Args,
    pub(super) new_bytes:usize,
    pub(super) held:Vec<Arc<pages::Shared>>,
    finer:Option<Cell<Arc<ColumnPlan>>>,
}

impl Inputs {
    // A keyed span can still be waiting for its first subscriber.
    // Admission charges its maker once. Pricing counts any unlanded bytes.
    pub(super) fn unread(args:&Args) -> f64 {
        args.iter().filter(|(_,s)|s.value.get().is_none())
            .map(|(s,_)|u64::from(s.len)).sum::<u64>() as f64
    }

    pub(super) fn new(node:Arc<ColumnPlan>,base:u64,rows:&RowSet,scope:&Scope) -> VortexResult<Self> {
        let (mut spans,mut cells) = (vec![],vec![]);
        let plan = pages::page_inputs(&node,rows,scope,&mut spans,&mut cells)?;
        let (args,new_bytes) = scope.keyed(spans);
        // A validity mask has the same coordinates as the stream it guards.
        let stream = match node.shape() { Shape::Validity { child,.. } => child, _ => &node };
        let finer = stream.refinement().filter(|_|!matches!(stream.shape(),Shape::Unopened(_))).cloned();
        Ok(Self { plan,base,args,new_bytes,held:scope.share(cells),finer })
    }

    pub(super) fn refine(&mut self,d:&Device,col:usize,rows:&RowSet,scope:&Scope) -> VortexResult<()> {
        let cell = self.finer.take().unwrap();
        let args = std::mem::take(&mut self.args);
        let read = |s|io::bytes(&args,s);
        let at = Arrived::new(&read,&d.lattice.ctx,scope);
        let Some(fine) = at.plan(&cell).ok().flatten() else {
            // If the description is unusable the coarse plan still suffices.
            let local = rows.shifted_back(self.base);
            *self = Self::new(self.plan.clone(),self.base,&local,at.scope)?;
            self.finer = None;
            return Ok(())
        };
        let (stream,mask) = match self.plan.shape() {
            Shape::Validity { child,valid } => (child,Some(valid)),
            _ => (&self.plan,None),
        };
        let fine = stream.refined(fine)?;
        let pages = match fine.shape() {
            Shape::Concat { row_ends,.. } => row_ends.len(),
            _ => 1,
        };
        d.lattice.rates.rcu(|old| {
            let mut book = Book::clone(old);
            book.record_width(col,fine.rows().div_ceil(pages.max(1) as u64));
            Arc::new(book)
        });
        let fine = match mask {
            Some(valid) => Arc::new(ColumnPlan::nullable(fine,valid.clone())?),
            None => fine,
        };
        let mut next = Self::new(fine,self.base,&rows.shifted_back(self.base),at.scope)?;
        next.held.append(&mut self.held);
        *self = next;
        Ok(())
    }
}

impl Device {
    // The next wave waits only for the part of a trip that queued work cannot cover.
    fn wait_bytes(&self) -> u64 {
        self.link.estimate().round_trip_bytes().saturating_sub(self.wants.bytes.load(Relaxed))
    }
}

impl File {
    // Until a refinement states its ends, the selected count is the lower
    // bound on coverage. Then visit whichever is fewer, pages or live rows.
    fn coverage(span:&Range<u64>,live:&RowSet,width:u64) -> u64 {
        if width==1 { return live.len() }
        let n = span.end-span.start;
        if n.div_ceil(width)<=live.len() {
            return (0..n.div_ceil(width)).map(|i| {
                let start = span.start+i*width;
                let end = start.saturating_add(width).min(span.end);
                if live.overlaps_range(start..end) { end-start } else { 0 }
            }).sum()
        }
        let (mut covered,mut through) = (0,0);
        live.visit_runs(|run| {
            let first = ((run.start-span.start)/width*width).max(through);
            through = (run.end-span.start).div_ceil(width).saturating_mul(width).min(n);
            covered += through.saturating_sub(first);
        });
        covered
    }

    pub(in crate::lattice::cursor::device) fn offer(&self,d:&Device,fields:Fields,after:&Await<'_,Op,Bytes>) -> (Args,u64) {
        let mut pending = (vec![],0);
        for want in fields {
            let (col,i,open) = match want {
                Want::Page(col,i,open) => (col,i,open),
                Want::Proof(i,index) => {
                    io::fetch(after,&mut pending,Some((self.g,Goal::Entries)),i,&self.cold[index].args);
                    continue
                }
            };
            let key = self.cols[col].0;
            let slot = &self.inputs[col][i];
            let mut guard = slot.lock();
            let Some(input) = guard.as_ref() else { assert!(!open); continue };
            let Some(cell) = &input.finer else {
                io::fetch(after,&mut pending,open.then_some((self.g,Goal::Open(key))),i,&input.args);
                continue
            };
            // Never speculate across an unresolved choice. Take stretch locks before inputs.
            if !open { continue }
            let cell = cell.clone();
            drop(guard);
            let page = &self.cols[col].2[i];
            let live = RowSet::union_all(self.users(page).map(|k|
                self.strip(k).state.lock().0.intersect(&RowSet::from_range(page.rows.clone()))));
            guard = slot.lock();
            let input = guard.as_mut().unwrap();
            let n = page.rows.end-page.rows.start;
            let mut goal = Goal::Open(key);
            if !live.is_empty() && live.len()<n {
                let mut spans = vec![];
                pages::needs(cell.erase().inputs(),&self.scope,&mut spans,&mut vec![]);
                let index = self.scope.keyed(spans).0;
                let bytes = Inputs::unread(&index);
                let width = d.lattice.rates.load().width(col).unwrap_or(1);
                let covered = Self::coverage(&page.rows,&live,width);
                let saved = Inputs::unread(&input.args)*((n-covered) as f64/n as f64);
                let wait = if bytes>0. { d.wait_bytes() } else { 0 };
                if saved>bytes+wait as f64 {
                    input.args = index;
                    goal = Goal::Field(key);
                }
            }
            if goal==Goal::Open(key) { input.finer = None }
            io::fetch(after,&mut pending,Some((self.g,goal)),i,&input.args);
        }
        pending
    }
}

impl File {
    /// Compare proofs independently of the order of exact tests. A map
    /// can spare every input of its test, including other columns.
    pub(super) fn proof(&self,d:&Device,state:&Facts) -> Option<(ConditionId,usize)> {
        let lattice = &d.lattice;
        let book = lattice.rates.load();
        let wait = d.wait_bytes() as f64;
        let facts = self.proofs.load();
        let tests = &facts.as_ref().unwrap().1;
        let (id,index,_,trial) = state.1.iter().filter_map(|&id| {
            let test = lattice.query.conditions.get(id);
            if test.can_fail() { return None }
            let needed = state.0.difference(&tests[id.0 as usize].1);
            let goal = Goal::Test(id);
            let generation = test.generation();
            self.cold.iter().enumerate().filter_map(|(index,table)| {
                let Table { range,col,kind,args,installed,.. } = table;
                if installed.load(Acquire) { return None }
                if !test.input.columns.contains(col) || *kind==Kind::Membership && test.membership().is_none()
                    || !needed.overlaps_range(range.clone()) { return None }
                let path = &lattice.query.columns[*col].path;
                let rate = book.return_on(goal,generation,path,*kind);
                let cost = Inputs::unread(args);
                let mut shared = false;
                let coarse:f64 = test.input.columns.iter().map(|&c| covering(&self.cols[c],range)
                    .filter(|&j|needed.overlaps_range(self.cols[c].2[j].rows.clone()))
                    .filter_map(|j| {
                        let page = self.inputs[c][j].lock();
                        let inputs = &page.as_ref()?.args;
                        shared |= args.iter().all(|(_,a)|inputs.iter().any(|(_,b)|Arc::ptr_eq(a,b)));
                        Some(Inputs::unread(inputs))
                    }).sum::<f64>()).sum();
                // A vocabulary that the page itself needs is already a required
                // read. Let it rule out the codes before asking for them.
                if shared && coarse>cost { return Some((id,index,f64::INFINITY,false)) }
                // For an untried source use the upper bound on avoidable work once.
                let saved = rate.map_or(coarse,|p|p*(coarse+wait));
                let cost = if cost==0. { 0. } else { cost+wait };
                (coarse>0. && saved>cost).then_some((id,index,saved/cost,rate.is_none()))
            }).max_by(|a,b|a.2.total_cmp(&b.2))
        }).max_by(|a,b|a.2.total_cmp(&b.2))?;
        if trial {
            let Table { col,kind,.. } = &self.cold[index];
            let path = &lattice.query.columns[*col].path;
            let goal = Goal::Test(id);
            let generation = lattice.query.conditions.get(id).generation();
            let mut won = false;
            lattice.rates.rcu(|old| {
                let mut book = Book::clone(old);
                won = book.trial(goal,generation,path,*kind);
                Arc::new(book)
            });
            if !won { return None }
        }
        Some((id,index))
    }

    pub(super) fn apply_proof(&self,d:&Device,push:&SendWork<'_>,fields:&mut Fields,i:usize) -> VortexResult<()> {
        let strip = self.strip(i);
        let (id,index) = strip.trial.lock().take().unwrap();
        let Table { range,col,kind,cell,args,installed } = &self.cold[index];
        let lattice = &d.lattice;
        let path = &lattice.query.columns[*col].path;
        let generation = lattice.query.conditions.get(id).generation();
        // Install the table once, under the same lock as a moving bound's
        // refresh. All later stretches see it through the ordinary proofs.
        if !installed.load(Acquire) {
            let mut tables = self.tables.lock();
            if !installed.load(Relaxed) {
                let read = |s|io::bytes(args,s);
                let at = Arrived::new(&read,&lattice.ctx,&self.scope);
                if let Some(table) = lattice.table(cell,&at) {
                    tables.push((range.clone(),vec![(*col,table)]));
                    self.proofs.store(Some(Arc::new((d.proof_version(),lattice.judge(&tables)?))));
                }
                installed.store(true,Release);
            }
        }
        let mut state = strip.state.lock();
        let before = state.0.intersect(&RowSet::from_range(range.clone()));
        let facts = self.proofs.load();
        let tests = &facts.as_ref().unwrap().1;
        let (_,accept,reject) = &tests[id.0 as usize];
        let decided = before.len()-before.difference(reject).difference(accept).len();
        for (_,_,reject) in tests { state.0 = state.0.difference(reject) }
        if state.0.difference(accept).is_empty() { state.1.retain(|&other|other!=id) }
        drop(state);
        lattice.rates.rcu(|old| {
            let mut book = Book::clone(old);
            book.observed((Goal::Test(id),generation),path,*kind,before.len(),decided);
            Arc::new(book)
        });
        self.choose(d,push,fields,Goal::Entries,i,None)?;
        Ok(())
    }
}
