//! A file is installed once, when its footer finishes. Only the planning
//! turn installs page inputs. The last handoff releases the file.
use super::*;
use std::sync::Weak;
#[path="decide.rs"] mod decide;
#[path="reduce.rs"] mod reduce;
#[path="advice.rs"] mod advice;

pub(super) struct File {
    g:usize, base:u64, end:u64, rows:u64,
    cols:Vec<Column>, known:Arc<[Arc<[Page]>]>, strips:planning::Layout,
    tables:plan::Tables, args:Args, proofs:ArcSwapOption<(u64,Tests)>,
    through:AtomicUsize, remaining:AtomicUsize,
    inputs:Vec<Vec<PlanInputs>>, retained:Vec<Vec<(AtomicUsize,Mutex<Option<Grant>>)> >,
    keys:Mutex<FxHashMap<Span,Weak<Slot<Bytes,Box<dyn FnOnce()+Send>>>>>,
    selected:Option<RowSet>, conditions:usize,
}
pub(crate) struct Strip {
    decision:Decision, state:Mutex<(RowSet,Vec<ConditionId>)>,
    applied:Vec<AtomicU64>, missing:AtomicUsize, left:AtomicUsize,
    deferred:Mutex<Vec<(usize,Range<usize>)>>, grant:Mutex<Option<(Grant,Option<bool>)>>,
    mark:Arc<AtomicU64>, gate:AtomicUsize,
}

impl Device {
    pub(super) fn describe(&self,g:usize,expose:&Expose<'_>,after:&Await<'_,Op,Bytes>) -> VortexResult<()> {
        let lattice = &self.lattice;
        let (file,base) = self.groups[g];
        let end = self.groups.get(g+1).map_or(lattice.plan.rows(),|p|p.1);
        let request = |goal,args:&Args| {
            let mut pending = (vec![],0);
            io::fetch(after,&mut pending,Some((g,goal)),0,args);
            io::offer(&self.wants,pending);
        };
        let (mut root,mut needs,mut args) = match self.opening[g].lock().take() {
            Some(turn) => turn,
            None => {
                self.records.file();
                let child = match lattice.plan.shape() {
                    Shape::Concat { .. } => lattice.plan.get(file)?,
                    _ => lattice.plan.clone(),
                };
                if g+1<self.groups.len() { expose(g+1,Goal::Describe,0,end) }
                (child,vec![],vec![])
            }
        };
        let selected_rows = lattice.query.rows.as_ref().map(|set|
            set.intersect(&RowSet::from_range(base..end)).shifted_back(base));
        let skip = selected_rows.as_ref().is_some_and(RowSet::is_empty);
        while !skip && let Some(cell) = root.refinement() {
            let cell = cell.erase();
            let more = if needs.is_empty() && !cell.inputs().is_empty() { cell.inputs().to_vec() }
            else {
                let values = pages::inputs(&needs,&|s|io::bytes(&args,s),&lattice.ctx,&mut vec![])?;
                match cell.parse_in(&Inputs(&values),Some(lattice.ctx.session()))? {
                    Step::Ready(value,_) => {
                        root = root.refined(value.downcast_ref::<Arc<Plan>>().unwrap().clone())?;
                        needs.clear();
                        continue
                    }
                    Step::More(more) => more,
                }
            };
            let mut spans = vec![];
            pages::needs(&more,&mut spans);
            needs.extend(more);
            let wave = arguments(spans);
            args.extend(wave.iter().cloned());
            *self.opening[g].lock() = Some((root,needs,args));
            request(Goal::Describe,&wave);
            return Ok(())
        }
        let rows = if skip { 0 } else { root.rows() };
        let cols = if rows==0 { vec![] } else { lattice.columns_of(&root,&self.records)? };
        let strips = lattice.stretches(&cols,rows);
        let through = AtomicUsize::new(strips.len());
        let known:Arc<[_]> = cols.iter().take(lattice.query.projected).map(|c| c.2.clone()).collect();
        let users:Vec<Vec<_>> = cols.iter().map(|c| c.2.iter()
            .map(|p| (AtomicUsize::new(overlaps(&strips,&p.rows).len()),Mutex::new(None))).collect()).collect();
        let inputs = cols.iter().map(|c| (0..c.2.len()).map(|_| PlanInputs::default())
            .collect::<Vec<_>>()).collect::<Vec<_>>();
        let mut spans = vec![];
        let tables = if cols.is_empty() { vec![] } else { lattice.zone_inputs(&root,&cols,&mut spans)? };
        let file = Arc::new(File { g,base,end,rows,cols,known,through,retained:users,inputs,tables,
            remaining:AtomicUsize::new(strips.len()),strips,keys:Mutex::default(),proofs:ArcSwapOption::empty(),
            selected:selected_rows,conditions:lattice.query.conditions.iter().count(),args:arguments(spans) });
        self.active[g].store(Some(file.clone()));
        request(Goal::Entries,&file.args);
        Ok(())
    }
    fn fund(&self,strip:&Strip,start:u64,charge:usize) -> Option<Grant> {
        let required = self.exposure(&self.history.lock(),start).0;
        let bank = self.budget.lock().unwrap();
        let grant = bank.fund_handoff(charge,required).or_else(|| {
            self.wait_memory.store(true,Release);
            bank.on_release(&self.wake);
            bank.fund_handoff(charge,required)
        })?;
        self.wait_memory.store(false,Release);
        drop(bank);
        let grant:Grant = Arc::new(grant);
        *strip.grant.lock() = Some((grant.clone(),(self.speculative && !required).then_some(false)));
        self.history.lock().push_back((start,strip.mark.clone()));
        Some(grant)
    }
}

impl File {
    fn at(&self,i:usize) -> &Strip {
        self.strips[i].1.get_or_init(|| {
            let range = self.strips[i].0.clone();
            let n = self.cols[..self.known.len()].iter().map(|c|covering(c,&range).len()).sum();
            let mut live = RowSet::from_range(range.clone());
            if let Some(rows) = &self.selected { live = live.intersect(rows) }
            Strip { decision:Decision::new(range,self.known.clone()),state:Mutex::new((live,vec![])),
                left:AtomicUsize::new(n),applied:(0..self.conditions).map(|_|AtomicU64::new(0)).collect(),
                grant:Default::default(),deferred:Default::default(),mark:Default::default(),
                gate:Default::default(),missing:Default::default() }
        })
    }
    fn users(&self,page:&Page) -> Range<usize> {
        let mut users = overlaps(&self.strips,&page.rows);
        users.end = users.end.min(self.through.load(Acquire));
        users
    }
    fn install(&self,i:usize) -> VortexResult<usize> {
        let span = &self.strips[i].0;
        let cols = &self.cols;
        let mut charge = 0;
        for (col,column) in cols.iter().enumerate() {
            for j in covering(column,span) {
                let page = &column.2[j];
                if page.rows.start<span.start { continue }
                let mut input = self.inputs[col][j].lock();
                if input.is_none() {
                    let mut spans = vec![];
                    let data = pages::codes(&column.1);
                    let plan = if matches!(data.shape(),Shape::Concat { .. }) { data.get(j)? } else { data.clone() };
                    let plan = plan::page_inputs(plan,&mut spans)?;
                    if column.3.get().is_none() && let Shape::Dict { values,.. } = column.1.shape() { pages::needs(values.entries().erase().inputs(),&mut spans); }
                    let (args,new_bytes) = plan::keyed(spans,&mut self.keys.lock());
                    *input = Some((plan,args,new_bytes));
                }
                let (plan,_,new_bytes) = input.as_ref().unwrap();
                charge += 2*plan.rows() as usize*plan.dtype().element_size().unwrap_or(16)+new_bytes;
            }
        }
        Ok(charge.max(1))
    }
    fn plan(&self,d:&Device,start:usize,expose:&Expose<'_>,push:&SendWork<'_>,fields:&mut Fields) -> VortexResult<usize> {
        let (lattice,cols,goal) = (&d.lattice,&self.cols,Goal::Visible(0));
        let tests = &lattice.query.conditions;
        let stop = if d.speculative {start+1} else {self.strips.len()};
        let mut units = 0;
        for i in start..stop {
            if i>=self.through.load(Acquire) { break }
            let span = &self.strips[i].0;
            if i>start && (i-start+d.flying.load(Acquire)+d.wants.0.len()>=d.slots ||
                !d.admit(self.base+span.start,None)) {
                expose(self.g,goal,i,self.base+span.start);
                break
            }
            units = i-start+1;
            let Some(grant) = d.fund(self.at(i),self.base+span.start,self.install(i)?) else {
                expose(self.g,goal,i,self.base+span.start);
                break
            };
            // The starting stretch bought this page. A later
            // user can outlive its buyer.
            for (col,c) in cols.iter().enumerate() {
                let j = page_at(c,span.end-1);
                let rows = &c.2[j].rows;
                if span.start<=rows.start && rows.end>span.end {
                    *self.retained[col][j].1.lock() = Some(grant.clone());
                }
            }
            let version = d.proof_version();
            let mut state = self.at(i).state.lock();
            // The same resident evidence can exclude a different
            // set of pages after a delivery. Only the planner writes.
            if self.proofs.load().as_ref().unwrap().0!=version {
                self.proofs.store(Some(Arc::new((version,lattice.judge(self.rows,&self.tables,&self.args)?))));
            }
            for (id,accept,reject) in &self.proofs.load().as_ref().unwrap().1 {
                self.at(i).applied[id.0 as usize].store(tests.get(*id).generation(),Release);
                state.0 = state.0.difference(reject);
                if tests.get(*id).is_usable() && !state.0.difference(accept).is_empty() { state.1.push(*id) }
            }
            drop(state);
            self.choose(d,push,fields,goal,i,None);
            if i+1==stop && stop<self.strips.len() { expose(self.g,goal,stop,self.base+span.end) }
            if i+1==self.strips.len() && self.g+1<d.groups.len() {
                d.planning.store(self.g+1,Release);
                d.begin_file(self.g+1,expose);
            }
        }
        Ok(units)
    }

    pub(super) fn offer(&self,d:&Device,fields:Fields,after:&Await<'_,Op,Bytes>) {
        let mut pending = (vec![],0);
        for (col,i,open) in fields {
            let input = self.inputs[col][i].lock();
            let Some((_,args,_)) = input.as_ref() else { assert!(!open); continue };
            io::fetch(after,&mut pending,open.then_some((self.g,Goal::Open(self.cols[col].0))),i,args);
        }
        io::offer(&d.wants,pending)
    }
    pub(super) fn run(&self,d:&Device,goal:Goal,range:Range<usize>,push:&SendWork<'_>,expose:&Expose<'_>,
        fields:&mut Fields,seat:&mut Seat,now:&dyn Fn()->u64) -> VortexResult<usize> {
        let (lattice,cols) = (&d.lattice,&self.cols);
        let tests = &lattice.query.conditions;
        let units = range.len();
        for i in range {
            match goal {
                Goal::Entries => {
                    self.proofs.store(Some(Arc::new((d.proof_version(),lattice.judge(self.rows,&self.tables,&self.args)?))));
                    d.begin_file(self.g,expose)
                }
                Goal::Rank => if i<self.through.load(Acquire) { self.choose(d,push,fields,goal,i,None) },
                Goal::Visible(_) => return self.plan(d,i,expose,push,fields),
                Goal::Open(key) => {
                    let col = key.index() as usize;
                    let column = &cols[col];
                    let page = &column.2[i];
                    let users = self.users(page);
                    let selected = users.map(|j| self.at(j).current(d,cols).map(|r| r.intersect(&RowSet::from_range(page.rows.clone()))))
                        .collect::<VortexResult<Vec<_>>>()?;
                    let rows = RowSet::union_all(selected);
                    let (plan,args,_) = self.inputs[col][i].lock().take().unwrap();
                    if rows.is_empty() {
                        page.land(Mutex::new(None), |user| self.resume(push,user,col));
                        continue
                    }
                    let n = rows.len();
                    let start = now();
                    let decoded = lattice.decode_page(column,&plan,page.rows.start,rows,&|s|io::bytes(&args,s))?;
                    let elapsed = now().saturating_sub(start);
                    d.records.page(lattice,col,n,&decoded,elapsed);
                    if !tests.is_empty() { seat.2.push((goal,n,0,elapsed)) }
                    page.land(decoded,|user| self.resume(push,user,col));
                }
                Goal::Test(id) => {
                    if i>=self.through.load(Acquire) { continue }
                    let Strip {decision:strip,state,..} = self.at(i);
                    let facts = self.proofs.load();
                    let accepted = &facts.as_ref().unwrap().1[id.0 as usize].1;
                    let live = state.lock().0.clone();
                    let under = live.difference(accepted);
                    if under.is_empty() {
                        self.choose(d,push,fields,goal,i,Some(accepted.clone()));
                        continue
                    }
                    let c = tests.get(id);
                    let start = now();
                    let n = under.len();
                    let version = c.generation();
                    let hits = lattice.filter_pages(id,cols,&strip.rows,&under)?;
                    let before = self.at(i).applied[id.0 as usize].swap(version,AcqRel);
                    if c.is_advice() && version>before && hits.is_empty() && n==live.len()
                        && let Some((_,Some(lost))) = self.at(i).grant.lock().as_mut() { *lost = true; }
                    seat.2.push((goal,n,n-hits.len(),now().saturating_sub(start)));
                    self.choose(d,push,fields,goal,i,Some(hits.union(accepted)))
                }
                Goal::Advice(_) => {
                    for (col,run) in std::mem::take(&mut *self.at(i).deferred.lock()) {
                        for j in run {
                            let page = &cols[col].2[j];
                            let mut used = false;
                            for k in self.users(page) {
                                used |= self.at(k).current(d,cols)?.overlaps_range(page.rows.clone());
                            }
                            self.payload(push,fields,col,j,used);
                        }
                    }
                }
                Goal::Emit(col) => {
                    for j in self.users(&cols[col].2[i]) {
                        if let Some(id) = d.advice[col] && self.at(j).missing.fetch_sub(1,AcqRel)==1 {
                            self.send(push,Goal::Advice(id),j..j+1)
                        }
                        if self.at(j).left.fetch_sub(1,AcqRel) == 1 {
                            self.signal(d,push,j,Goal::Groups);
                        }
                    }
                }
                Goal::Groups => {
                    let live = self.at(i).current(d,cols)?;
                    let pieces = self.pieces(d,live.len()) as usize;
                    self.send(push,Goal::Reduce(i),0..pieces);
                }
                Goal::Reduce(index) => self.reduce(d,seat,now,index,i)?,
                _ => unreachable!(),
            }
        }
        Ok(units)
    }
}
