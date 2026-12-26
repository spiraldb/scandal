//! One issuer walks the bank in row order. It publishes the entire
//! funded prefix of columns before moving on to the following group.
use super::*;
use scandal_next_core::cursor::Push;
use scandal_next_core::Reservation;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

struct Pack {
    spans: Vec<(Span,ByteBuffer)>,
    order: Vec<usize>,
    _charge: Reservation,
}

pub(super) struct Dense {
    admission: Mutex<(Bank<Engine>,usize,bool)>,
    packs: Vec<ArcSwapOption<Pack>>,
    costs: Vec<AtomicU64>,
}

impl Dense {
    pub fn new(bank:Bank<Engine>, groups:usize, width:usize) -> Self {
        Self {
            admission: Mutex::new((bank,0,false)),
            packs: (0..groups).map(|_| ArcSwapOption::empty()).collect(),
            costs: (0..width).map(|_| AtomicU64::new(u64::MAX)).collect(),
        }
    }

    pub fn fill(&self, columns:&[Column], read:&Read<'_>, push:&Push<'_,Goal>, floor:u64) {
        let mut state = self.admission.lock();
        if state.2 { return }
        state.2 = true;
        while state.1 < self.packs.len() {
            let i = state.1;
            let mut charge = 0;
            let mut order = vec![];
            let mut spans = vec![];
            for (col,column) in columns.iter().enumerate() {
                let plan = column.1.get(i).unwrap();
                spans.clear();
                pages::demands(&plan,&mut spans);
                let bytes:usize = spans.iter().map(|s| s.len as usize).sum();
                // One input, one expanded column and its packed view.
                // Variable-width backing remains an estimate.
                let expanded = plan.rows() as usize * plan.dtype().element_size().unwrap_or(16);
                charge += bytes + 2*expanded;
                let measured = self.costs[col].load(Relaxed);
                let ns = if measured==u64::MAX { bytes as u64 } else { measured };
                order.push((ns,col));
            }
            let Some(grant) = state.0.fund_handoff(charge) else { break };
            state.1 += 1;
            drop(state);
            order.sort_unstable_by_key(|&(ns,_)| std::cmp::Reverse(ns));
            let pack = Pack { spans:pages::issue(columns,i,read),
                order:order.iter().map(|&(_,col)| col).collect(), _charge:grant };
            self.packs[i].store(Some(Arc::new(pack)));
            // Each bundle owns a contiguous prefix in decreasing cost.
            // Leave no short tail unless the entire group is small.
            let mut left:u64 = order.iter().map(|x| x.0).sum();
            let (mut start,mut work) = (0,0);
            for (j,(cost,_)) in order.into_iter().enumerate() {
                work += cost;
                left -= cost;
                if j+1==columns.len() || work>=floor && left>=floor {
                    push(Goal::Emit(i),start..j+1,j+1-start);
                    start = j+1;
                    work = 0;
                }
            }
            state = self.admission.lock();
        }
        state.2 = false;
    }

    pub fn decode(&self, l:&Lattice, columns:&[Column], i:usize, rank:usize, clock:&dyn Fn()->u64) -> usize {
        let pack = self.packs[i].load();
        let pack = pack.as_ref().unwrap();
        let col = pack.order[rank];
        let column = &columns[col];
        let page = &column.2[i];
        let start = clock();
        let data = l.decode(column,i,RowSet::from_range(page.rows.clone()),&|s| pages::landed(&pack.spans,s));
        page.land(data, |_| unreachable!());
        self.costs[col].fetch_min(clock().saturating_sub(start),Relaxed);
        col
    }

    pub fn release(&self, i:usize) { self.packs[i].store(None); }
}
