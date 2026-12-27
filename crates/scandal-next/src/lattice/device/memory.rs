//! The admission window can expose many strips. Only the first live
//! delivery and the operations on its path can borrow.
use super::*;

pub(in super::super) fn buffers(array:&ArrayRef) -> impl Iterator<Item=(usize,usize)> + '_ {
    array.depth_first_traversal().flat_map(|a|a.buffers())
        .map(|b|(b.as_ptr() as usize,b.len()))
}

impl Device {
    pub(in super::super) fn retry(&self) {
        let reads = self.blocked.swap(false,AcqRel);
        let parked = !self.retry.is_empty();
        while let Some(gate) = self.retry.pop() { gate.landed() }
        if parked || reads { (self.notify)() }
        if reads {
            self.changed();
            self.scan.nudge();
        }
    }

    // Serialize promotion with the decision to sleep. A release in
    // another scan is serialized with registration by the bank.
    pub(in super::super) fn promoted(&self) {
        drop(self.history.lock());
        self.retry()
    }

    pub(super) fn retired(&self,mark:&AtomicU64) {
        let mut path = self.history.lock();
        mark.store(u64::MAX,Release);
        let head = path.front().is_some_and(|(_,m)|std::ptr::eq(m.as_ref(),mark));
        if !head { return }
        while path.front().is_some_and(|(_,m)|m.load(Acquire)==u64::MAX) { path.pop_front(); }
        drop(path);
        self.memory.handoff(&self.wake);
        self.retry();
    }

    pub(in super::super) fn urgent(&self,path:&Path,(g,goal):Op,i:usize) -> bool {
        let Some(&(at,ref mark)) = path.front() else {
            return goal==Goal::Describe && self.planning.load(Acquire)==g
        };
        if goal==Goal::Describe { return false }
        let end = mark.load(Acquire).max(at.saturating_add(1));
        let Some(file) = self.active[g].load_full() else { return false };
        let decision = |k| (at..end).contains(&file.position(k));
        let (Goal::Open(col) | Goal::Field(col)) = goal else { return decision(i) };
        let page = &file.cols[col].2[i];
        page.any_waiter(|&(test,k)| {
            if test.is_some() { return decision(k) }
            file.users(page).any(|j| {
                if file.position(j)==at { return true }
                // The strip settling a shared payload waits for its own advice
                // first. Its other projections have no such claim.
                self.advice[col].is_some() && file.strip(j).deferred.lock().iter().any(|(c,run)|
                    run.clone().any(|p|file.users(&file.cols[*c].2[p]).any(|k|file.position(k)==at)))
            })
        })
    }

    pub(super) fn decode(&self,op:Op,i:usize,bytes:usize,park:impl FnOnce()->Resume) -> Option<Charge> {
        let path = self.history.lock();
        self.memory.take(bytes,self.urgent(&path,op,i),&self.wake,||self.retry.push(park()))
    }
}
