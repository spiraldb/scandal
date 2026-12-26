//! The core owns one program per layout. Opens and runs refer to a
//! contiguous list of existing plan nodes, including already paid opens.
use super::*;
use vortex_session::VortexSession;

pub(super) enum Op {
    Open(usize,Range<usize>,bool),
    Cell(Arc<dyn AnyCell>,Range<usize>,bool),
    Decode(Range<usize>),
    Page(usize,Range<usize>),
    Whole(usize),
    Slice(u64),
    Eval(Recipe),
    Filter(Arc<recipes::Residual>),
    Pack(FieldNames,bool),
    Groups(Arc<recipes::Groups>),
}

pub(super) struct Program {
    session: VortexSession,
    pub cuts: Option<Arc<CutCosts>>,
    sources: Arc<[Source]>,
    pub listings: FxHashMap<u32,crate::seam::Sources>,
    pub ops: SmallVec<[(Work,Op);3]>,
    pub pages: SmallVec<[(Range<u64>,Arc<ColumnPlan>);1]>,
    pub order: Vec<Option<Option<plan::Value>>>,
    pub fragments: FxHashMap<usize,Vec<Option<Bytes>>>,
}

impl Program {
    pub fn new(l:&Lattice,sources:Arc<[Source]>) -> Self {
        Self { session:l.ctx.session().clone(), cuts:None, sources, listings:FxHashMap::default(), ops:SmallVec::new(), pages:SmallVec::new(), order:vec![], fragments:FxHashMap::default() }
    }

    fn parse<T: Send + Sync + 'static>(&self,slot:u32,input:Inputs<'_,Engine>,order:Range<usize>,discover:bool,
             make:impl FnOnce(&plan::Inputs)->VortexResult<plan::Step<T>>) -> VortexResult<Step> {
        let mut bytes = input.bytes.iter();
        let mut values = input.values.iter().copied();
        let mut args = SmallVec::<[_;2]>::new();
        for index in order {
            args.push(match &self.order[index] {
                None => {
                    let mut next = || bytes.next().cloned().ok_or_else(|| vortex_err!("missing span"));
                    let b = if let Some(parts) = self.fragments.get(&index) {
                        let parts = parts.iter().map(|v| v.clone().map_or_else(&mut next,Ok))
                            .collect::<VortexResult<Vec<_>>>()?;
                        Bytes::concat(&parts)
                    } else { next()? };
                    b.input()
                }
                Some(Some(v)) => plan::Input::Value(v.clone()),
                Some(None) => plan::Input::Value(held(values.next().flatten())?),
            });
        }
        args.extend(bytes.map(|b| b.clone().input()));
        Ok(match make(&plan::Inputs(&args))? {
            plan::Step::Ready(v,n) => Step::Ready(Value::new(v),n),
            plan::Step::More(needs) if discover => Step::Ready(Value::new(needs),0),
            plan::Step::More(needs) => Step::More(needs.into_iter().map(|need| {
                let Need::Bytes(b) = need else { vortex_bail!("the seam cannot extend a recipe with a cell") };
                span(self.listings.get(&slot).unwrap_or(&Default::default()),&self.sources,b)
            }).collect::<VortexResult<_>>()?),
        })
    }

    fn whole(&self,leaf:&Leaf,opened:&plan::Opened) -> bool {
        let whole = leaf.cuts(Some(opened)) != plan::Cuts::Anywhere;
        if let Some(counts) = &self.cuts {
            counts.observe(whole);
        }
        whole
    }

    fn decode(&self,input:Inputs<'_,Engine>,range:Range<usize>,whole:bool) -> VortexResult<Step> {
        fn codec(plan:&ColumnPlan) -> &Arc<dyn plan::ErasedCodec> {
            let Shape::Leaf(leaf) = plan.shape() else { unreachable!() };
            leaf.codec()
        }
        let pieces = &self.pages[range];
        let materialize = if whole {
            let Shape::Leaf(leaf) = pieces[0].1.shape() else { unreachable!() };
            self.whole(leaf,&held(input.values[0])?)
        } else { false };
        let mut ctx = ExecutionCtx::new(self.session.clone());
        let mut values = input.values.iter();
        let mut arrays = SmallVec::<[ArrayRef;1]>::new();
        for run in pieces.chunk_by(|a,b| Arc::ptr_eq(codec(&a.1),codec(&b.1))) {
            let mut parts = SmallVec::<[Piece;1]>::with_capacity(run.len());
            for (page,_) in run {
                let opened = held(values.next().copied().flatten())?;
                let span = input.rows.start.max(page.start)..input.rows.end.min(page.end);
                let mask = input.under.as_set().slice_to_mask(span.clone()).ok_or_else(|| vortex_err!("empty piece"))?;
                parts.push(Piece { opened, rows: span.start-page.start..span.end-page.start, mask });
            }
            #[cfg(feature = "counters")]
            let _sample = crate::counters::codec();
            let array = codec(&run[0].1).decode_erased(&parts,&mut ctx)?;
            vortex_ensure!(array.len() == parts.iter().map(|p| p.mask.true_count()).sum::<usize>(), "wrong decoded length");
            arrays.push(array);
        }
        let array = if arrays.len() == 1 { arrays.pop().unwrap() } else {
            let dtype = arrays.first().ok_or_else(|| vortex_err!("empty run"))?.dtype().clone();
            ChunkedArray::try_new(arrays.into_vec(),dtype)?.into_array()
        };
        vortex_ensure!(array.len() as u64 == input.under.count(), "wrong decoded length");
        // A codec can return a deferred compressed array. Materialize
        // once here or both slices would still unpack the whole page.
        Ok(array_step(if materialize { array.execute::<vortex_array::Canonical>(&mut ctx)?.into_array() } else { array }))
    }
}

impl Recipes<Engine> for Program {
    fn run(&self,slot:u32,input:Inputs<'_,Engine>) -> VortexResult<Step> {
        let (_work,op) = &self.ops[slot as usize];
        #[cfg(feature = "counters")]
        let _sample = {
            counters::recipe();
            counters::sample(match _work {
                Work::Cell(_) | Work::Open(_) => Phase::Open,
                Work::Eval(..) => { counters::evaluation(); Phase::Filter },
                Work::Emit => Phase::Emit,
                Work::Narrow(_) | Work::Decode(_) => Phase::Decode,
            })
        };
        match op {
            Op::Eval(recipe) => recipe(input),
            Op::Filter(test) => test.filter(input,&self.session),
            Op::Groups(groups) => groups.run(input,&self.session),
            Op::Pack(names,ranked) => recipes::pack(input,&self.session,names,*ranked),
            Op::Cell(cell,args,discover) => self.parse(slot,input,args.clone(),*discover,|a| cell.parse_in(a,Some(&self.session))),
            Op::Open(i,args,discover) => {
                let Shape::Leaf(leaf) = self.pages[*i].1.shape() else { unreachable!() };
                self.parse(slot,input,args.clone(),*discover,|a| leaf.open(a))
            }
            Op::Decode(range) => self.decode(input,range.clone(),false),
            Op::Whole(i) => self.decode(input,*i..*i+1,true),
            Op::Slice(base) => {
                let array = input.values[0].and_then(Value::downcast_ref::<ArrayRef>)
                    .ok_or_else(|| vortex_err!("missing decoded page"))?;
                let span = input.rows;
                let part = array.slice((span.start-base) as usize..(span.end-base) as usize)?;
                let mask = input.under.as_set().slice_to_mask(span).ok_or_else(|| vortex_err!("empty page"))?;
                let slice = if mask.all_true() { part } else { part.filter(mask)? };
                Ok(Step::Ready(Value::new(slice),0))
            }
            Op::Page(i,args) => {
                let Shape::Leaf(leaf) = self.pages[*i].1.shape() else { unreachable!() };
                let n = input.rows.end-input.rows.start;
                self.parse(slot,input,args.clone(),false,|args| {
                    let plan::Step::Ready(opened,_) = leaf.open(args)? else {
                        vortex_bail!("fixed page requested more inputs")
                    };
                    let materialize = leaf.cuts(None) == plan::Cuts::Unknown && self.whole(leaf,&opened);
                    let piece = Piece { opened, rows:0..n, mask: vortex_mask::Mask::new_true(n as usize) };
                    #[cfg(feature = "counters")]
                    let _sample = crate::counters::codec();
                    let mut ctx = ExecutionCtx::new(self.session.clone());
                    let array = leaf.codec().decode_erased(&[piece],&mut ctx)?;
                    vortex_ensure!(array.len() as u64 == n,"wrong page length");
                    let array = if materialize { array.execute::<vortex_array::Canonical>(&mut ctx)?.into_array() } else { array };
                    let size = array.nbytes() as usize;
                    Ok(plan::Step::Ready(array,size))
                })
            }
        }
    }
}
