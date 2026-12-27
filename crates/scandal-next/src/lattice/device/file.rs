//! A file is installed once, when its footer finishes. Only the planning
//! turn installs page inputs. The last handoff releases the file.
use super::*;
use pages::Arrived;
use crate::plan::AnyCell;
#[path="decide.rs"] mod decide;
#[path="reduce.rs"] mod reduce;
#[path="advice.rs"] mod advice;

pub(super) struct File {
    g:usize, base:u64, end:u64, at:u64, rows:u64,
    cols:Vec<Column>, known:Arc<[Arc<[Page]>]>, strips:planning::Layout,
    tables:Mutex<plan::Tables>, cold:Vec<(usize,Arc<dyn AnyCell>)>, args:Args, proofs:ArcSwapOption<(u64,Tests)>,
    through:AtomicUsize, remaining:AtomicUsize,
    inputs:Vec<Vec<PlanInputs>>, retained:Vec<Vec<(AtomicUsize,Mutex<Option<Grant>>)> >,
    selected:Option<RowSet>, conditions:usize, pub(super) scope:plan::Scope,
}
pub(crate) struct Strip {
    decision:Decision, state:Mutex<Facts>,
    missing:AtomicUsize, left:AtomicUsize,
    deferred:Mutex<Vec<(usize,Range<usize>)>>, grant:Mutex<Option<(Grant,Option<bool>)>>,
    mark:Arc<AtomicU64>, gate:AtomicUsize,
}

impl Device {
    pub(super) fn describe(&self,g:usize,expose:&Expose<'_>,after:&Await<'_,Op,Bytes>) -> VortexResult<()> {
        let lattice = &self.lattice;
        // A dense catalog may settle the whole reduction before we visit a group.
        if g==0 && !self.prefix && lattice.query.rows.is_none() && lattice.query.conditions.is_empty()
            && let Some(Output::Aggregate { keys, requests }) = lattice.query.aggregate()
            && keys.is_empty() && let Some(answer) = lattice.plan.scalar_partial(requests,&mut lattice.ctx.clone()) {
            let all = Stretch::<()>::new(0..lattice.plan.rows(),Arc::default());
            all.settle((),|_,_|unreachable!());
            self.scan.delivered(&all);
            self.enqueue(0,RowSet::empty(),answer,None);
            return Ok(())
        }
        let (file,Range { start:base,end },at) = self.groups[g].clone();
        let request = |goal,args:&Args,scope:&plan::Scope| {
            let mut pending = (vec![],0);
            io::fetch(after,&mut pending,Some((g,goal)),0,args);
            scope.offer(&self.wants,pending);
        };
        let selected_rows = lattice.query.rows.as_ref().map(|set|
            set.intersect(&RowSet::from_range(base..end)).shifted_back(base));
        let skip = selected_rows.as_ref().is_some_and(RowSet::is_empty) || {
            let mut ctx = lattice.ctx.clone();
            lattice.query.conditions.iter().map(|c| Ok(c.judge(&self.catalog,base..end,false,&mut ctx)?.reject.len()==end-base))
                .collect::<VortexResult<Vec<_>>>()?.contains(&true)
        };
        let (mut root,mut args,mut scope) = match self.opening[g].lock().take() {
            Some(turn) => turn,
            None => {
                self.records.file();
                let child = match lattice.plan.shape() {
                    // Never ask a format for what is excluded.
                    _ if skip => lattice.plan.clone(),
                    Shape::Concat { .. } => lattice.plan.get(file)?,
                    _ => lattice.plan.clone(),
                };
                if g+1<self.groups.len() { expose(g+1,Goal::Describe,0,at+end-base) }
                (child,vec![],plan::Scope::below(&self.scope))
            }
        };
        let (mut rows,mut cols,mut strips,mut tables,mut cold) = (0,vec![],vec![0..0],vec![],vec![]);
        if !skip {
            // The footer, then the layouts of the columns. Each turn asks for all it lacks.
            let read = |s|io::bytes(&args,s);
            if self.named { scope.names.add(root.objects().iter().cloned()) }
            let mut seen = Arrived::new(&read,&lattice.ctx,&scope);
            while let Shape::Unopened(cell) = root.shape() && let Some(value) = seen.value(&cell.erase())? {
                root = root.refined(value.downcast_ref::<Arc<Plan>>().unwrap().clone())?;
                if self.named && !root.objects().is_empty() {
                    drop(seen);
                    scope.names.add(root.objects().iter().cloned());
                    seen = Arrived::new(&read,&lattice.ctx,&scope);
                }
            }
            let layout = if seen.missing.borrow().is_empty() && root.rows()>0 { lattice.columns_of(&root,&seen,&self.records)? } else { None };
            let (missing,held) = (seen.missing.take(),seen.held.take());
            if !missing.is_empty() {
                let wave = scope.keyed(missing).0;
                args.extend(wave.iter().cloned());
                let mut opening = self.opening[g].lock();
                *opening = Some((root,args,scope));
                request(Goal::Describe,&wave,&opening.as_ref().unwrap().2);
                return Ok(())
            }
            if let Some((c,s,found)) = layout && !s.is_empty() && let Some((t,more)) = lattice.zone_inputs(root.rows(),found,&seen,false)? {
                match if !self.prefix && selected_rows.is_none() { lattice.answer(root.rows(),&t)? } else { None } {
                    Some(answer) => self.enqueue(base,RowSet::empty(),answer,None),
                    None => (rows,cols,strips,tables,cold) = (root.rows(),c,s,t,more),
                }
            }
            scope.hold(held);
        }
        let mut spans = vec![];
        for (_,cell) in &cold { pages::needs(cell.inputs(),&scope,&mut spans,&mut vec![]) }
        args.extend(scope.keyed(spans).0);
        let strips:planning::Layout = strips.into_iter().map(|r|(r,OnceLock::new())).collect();
        let through = AtomicUsize::new(strips.len());
        let known:Arc<[_]> = cols.iter().take(lattice.query.projected).map(|c| c.2.clone()).collect();
        let users:Vec<Vec<_>> = cols.iter().map(|c| c.2.iter()
            .map(|p| (AtomicUsize::new(overlaps(&strips,&p.rows).len()),Mutex::new(None))).collect()).collect();
        let inputs = cols.iter().map(|c| c.2.iter().map(|_|PlanInputs::default()).collect()).collect();
        let file = Arc::new(File { g,base,end,at,rows,cols,known,through,retained:users,inputs,tables:Mutex::new(tables),cold,
            remaining:AtomicUsize::new(strips.len()),strips,proofs:ArcSwapOption::empty(),
            selected:selected_rows,conditions:lattice.query.conditions.iter().count(),args,scope });
        self.active[g].store(Some(file.clone()));
        request(Goal::Entries,&file.args,&file.scope);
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
    fn strip(&self,i:usize) -> &Strip {
        self.strips[i].1.get_or_init(|| {
            let range = self.strips[i].0.clone();
            let n = self.cols[..self.known.len()].iter().map(|c|covering(c,&range).len()).sum();
            let mut live = RowSet::from_range(range.clone());
            if let Some(rows) = &self.selected { live = live.intersect(rows) }
            Strip { decision:Decision::new(range,self.known.clone()),state:Mutex::new((live,vec![],vec![0;self.conditions],None)),
                left:AtomicUsize::new(n),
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
                if page.rows.start<span.start || page.value.get().is_some() { continue }
                let mut input = self.inputs[col][j].lock();
                if input.is_none() {
                    let (mut spans,mut cells) = (vec![],vec![]);
                    let plan = pages::page_inputs(pages::codes(&column.1),page.rows.clone(),&self.scope,&mut spans,&mut cells)?;
                    if column.3.get().is_none() && let Shape::Dict { values,.. } = column.1.shape() {
                        pages::needs(&[Need::Value(values.entries().erase())],&self.scope,&mut spans,&mut cells);
                    }
                    let (args,new_bytes) = self.scope.keyed(spans);
                    *input = Some((plan,args,new_bytes,self.scope.share(cells)));
                }
                let (plan,_,new_bytes,_) = input.as_ref().unwrap();
                charge += 2*(page.rows.end-page.rows.start) as usize*plan.dtype().element_size().unwrap_or(16)+new_bytes;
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
            if i>start && (i-start+d.flying.load(Acquire)+d.wants.0.len()>=d.slots() ||
                !d.admit(self.at+span.start,None)) {
                expose(self.g,goal,i,self.at+span.start);
                break
            }
            units = i-start+1;
            let Some(grant) = d.fund(self.strip(i),self.at+span.start,self.install(i)?) else {
                expose(self.g,goal,i,self.at+span.start);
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
            let mut state = self.strip(i).state.lock();
            // The same resident evidence can exclude a different
            // set of pages after a delivery. Only the planner writes.
            if self.proofs.load().as_ref().unwrap().0!=version {
                self.proofs.store(Some(Arc::new((version,lattice.judge(&self.tables.lock())?))));
            }
            for (id,accept,reject) in &self.proofs.load().as_ref().unwrap().1 {
                state.2[id.0 as usize] = tests.get(*id).generation();
                state.0 = state.0.difference(reject);
                if tests.get(*id).is_usable() && !state.0.difference(accept).is_empty() { state.1.push(*id) }
            }
            drop(state);
            self.choose(d,push,fields,goal,i,None)?;
            if i+1==stop && stop<self.strips.len() { expose(self.g,goal,stop,self.at+span.end) }
            if i+1==self.strips.len() { d.advance(self.g+1,expose) }
        }
        Ok(units)
    }

    fn release_payload(&self,d:&Device,push:&SendWork<'_>,fields:&mut Fields,seat:&mut Seat,
        now:&dyn Fn()->u64,i:usize) -> VortexResult<()> {
        let cols = &self.cols;
        for (col,run) in std::mem::take(&mut *self.strip(i).deferred.lock()) {
            for j in run {
                let page = &cols[col].2[j];
                let mut used = false;
                for k in self.users(page) {
                    used |= self.strip(k).current(d,cols,seat,now)?.overlaps_range(page.rows.clone());
                }
                self.payload(push,fields,col,j,used);
            }
        }
        Ok(())
    }

    pub(super) fn offer(&self,fields:Fields,after:&Await<'_,Op,Bytes>) -> (Args,u64) {
        let mut pending = (vec![],0);
        for (col,i,open) in fields {
            let input = self.inputs[col][i].lock();
            let Some((_,args,..)) = input.as_ref() else { assert!(!open); continue };
            io::fetch(after,&mut pending,open.then_some((self.g,Goal::Open(self.cols[col].0))),i,args);
        }
        pending
    }
    pub(super) fn run(&self,d:&Device,goal:Goal,range:Range<usize>,push:&SendWork<'_>,expose:&Expose<'_>,
        fields:&mut Fields,seat:&mut Seat,now:&dyn Fn()->u64) -> VortexResult<usize> {
        let (lattice,cols) = (&d.lattice,&self.cols);
        let tests = &lattice.query.conditions;
        let units = range.len();
        for i in range {
            match goal {
                Goal::Entries => {
                    let read = |s|io::bytes(&self.args,s);
                    let at = Arrived::new(&read,&lattice.ctx,&self.scope);
                    let cold:Vec<_> = self.cold.iter().filter_map(|(i,cell)|Some((*i,lattice.table(cell,&at)?))).collect();
                    if !cold.is_empty() { self.tables.lock().push((0..self.rows,cold)) }
                    self.proofs.store(Some(Arc::new((d.proof_version(),lattice.judge(&self.tables.lock())?))));
                    d.begin_file(self.g,expose)
                }
                Goal::Rank => if i<self.through.load(Acquire) { self.choose(d,push,fields,goal,i,None)? },
                Goal::Visible(_) => return self.plan(d,i,expose,push,fields),
                Goal::Open(col) => {
                    let column = &cols[col];
                    let page = &column.2[i];
                    let selected = self.users(page).map(|j| self.strip(j).current(d,cols,seat,now).map(|r| r.intersect(&RowSet::from_range(page.rows.clone()))))
                        .collect::<VortexResult<Vec<_>>>()?;
                    let rows = RowSet::union_all(selected);
                    let (plan,mut args,new_bytes,mut cells) = self.inputs[col][i].lock().take().unwrap();
                    if rows.is_empty() {
                        page.land(Mutex::new(None), |user| self.resume(push,user,col));
                        continue
                    }
                    let n = rows.len();
                    let start = now();
                    let read = |s|io::bytes(&args,s);
                    let at = Arrived::new(&read,&lattice.ctx,&self.scope);
                    let decoded = lattice.decode_page(col,column,&plan,rows,&at)?;
                    let (missing,edges) = (at.missing.take(),at.edges.take());
                    let Some(decoded) = decoded else {
                        for (cell,value) in at.made() {
                            let kept = self.scope.share(vec![cell]);
                            *kept[0].1.lock() = Some(value);
                            cells.extend(kept);
                        }
                        args.extend(self.scope.keyed(missing).0);
                        *self.inputs[col][i].lock() = Some((plan,args,new_bytes,cells));
                        fields.push((col,i,true));
                        continue
                    };
                    let elapsed = now().saturating_sub(start);
                    d.records.page(lattice,col,n,&decoded,elapsed);
                    if !tests.is_empty() { seat.2.push((goal,n,0,elapsed)) }
                    page.land(decoded,|user| self.resume(push,user,col));
                    // Elements at the edge of a page belong to its neighbour too.
                    if !edges.is_empty() {
                        for near in [i.wrapping_sub(1),i+1] {
                            if let Some(input) = self.inputs[col].get(near) && let Some(input) = input.lock().as_mut() {
                                input.1.extend(args.iter().filter(|a|edges.contains(&a.0)).cloned());
                            }
                        }
                    }
                }
                Goal::Test(id) => {
                    if i>=self.through.load(Acquire) { continue }
                    let Strip {decision:strip,state,..} = self.strip(i);
                    let facts = self.proofs.load();
                    let accepted = &facts.as_ref().unwrap().1[id.0 as usize].1;
                    let live = state.lock().0.clone();
                    let under = live.difference(accepted);
                    if under.is_empty() {
                        self.choose(d,push,fields,goal,i,Some(accepted.clone()))?;
                        continue
                    }
                    let c = tests.get(id);
                    let version = c.generation();
                    let hits = match lattice.test_rows(id,cols,&strip.rows,&under,seat,now) {
                        // The rows before the failure may be all that a limit needs.
                        Err(cause) if d.prefix => {
                            let (hits,end) = lattice.before_failure(id,cols,&strip.rows,&under)?;
                            let mut state = state.lock();
                            state.0 = state.0.intersect(&RowSet::from_range(0..end));
                            state.3 = Some(cause);
                            hits
                        }
                        hits => hits?,
                    };
                    let before = std::mem::replace(&mut state.lock().2[id.0 as usize],version);
                    if c.is_advice() && version>before && hits.is_empty() && under.len()==live.len()
                        && let Some((_,Some(lost))) = self.strip(i).grant.lock().as_mut() { *lost = true; }
                    self.choose(d,push,fields,goal,i,Some(hits.union(accepted)))?
                }
                Goal::Advice(_) => {
                    self.release_payload(d,push,fields,seat,now,i)?;
                }
                Goal::Emit(col) => {
                    for j in self.users(&cols[col].2[i]) {
                        if d.advice[col].is_some() && self.strip(j).missing.fetch_sub(1,AcqRel)==1 {
                            self.release_payload(d,push,fields,seat,now,j)?;
                        }
                        if self.strip(j).left.fetch_sub(1,AcqRel) == 1 {
                            self.signal(d,push,j,Goal::Groups);
                        }
                    }
                }
                Goal::Groups => {
                    let live = self.strip(i).current(d,cols,seat,now)?;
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
